#include "transport/rpc_client.h"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

#include "transport/fault.h"

namespace shardkv {

void configureSocket(int fd, int timeoutMs) {
  timeval tv;
  tv.tv_sec = timeoutMs / 1000;
  tv.tv_usec = (timeoutMs % 1000) * 1000;
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

int connectWithTimeout(const std::string& host, uint16_t port, int timeoutMs) {
  addrinfo hints{};
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* res = nullptr;
  if (getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &res) != 0 || !res) return -1;

  int fd = ::socket(res->ai_family, res->ai_socktype, res->ai_protocol);
  if (fd < 0) { freeaddrinfo(res); return -1; }

  int flags = fcntl(fd, F_GETFL, 0);
  fcntl(fd, F_SETFL, flags | O_NONBLOCK);
  int rc = ::connect(fd, res->ai_addr, res->ai_addrlen);
  freeaddrinfo(res);
  if (rc < 0 && errno != EINPROGRESS) { ::close(fd); return -1; }
  if (rc < 0) {
    pollfd p{fd, POLLOUT, 0};
    if (poll(&p, 1, timeoutMs) <= 0) { ::close(fd); return -1; }
    int err = 0;
    socklen_t len = sizeof(err);
    getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len);
    if (err != 0) { ::close(fd); return -1; }
  }
  fcntl(fd, F_SETFL, flags);
  configureSocket(fd, timeoutMs);
  return fd;
}

static bool stillOpen(int fd) {
  char c;
  ssize_t r = ::recv(fd, &c, 1, MSG_PEEK | MSG_DONTWAIT);
  if (r == 0) return false;
  if (r < 0) return errno == EAGAIN || errno == EWOULDBLOCK;
  return false;
}

RpcClient::~RpcClient() { closeAll(); }

void RpcClient::closeAll() {
  std::lock_guard<std::mutex> g(mu_);
  for (auto& kv : idle_)
    for (int fd : kv.second) ::close(fd);
  idle_.clear();
}

int RpcClient::acquire(const NodeAddr& to, int timeoutMs, bool& fromPool) {
  {
    std::lock_guard<std::mutex> g(mu_);
    auto& v = idle_[key(to)];
    while (!v.empty()) {
      int fd = v.back();
      v.pop_back();
      if (!stillOpen(fd)) { ::close(fd); continue; }
      configureSocket(fd, timeoutMs);
      fromPool = true;
      return fd;
    }
  }
  fromPool = false;
  return connectWithTimeout(to.host, to.port, timeoutMs);
}

void RpcClient::release(const NodeAddr& to, int fd) {
  std::lock_guard<std::mutex> g(mu_);
  idle_[key(to)].push_back(fd);
}

bool RpcClient::callRaw(const NodeAddr& to, const std::string& frameBytes, int timeoutMs, Frame& reply) {
  FaultTable& ft = FaultTable::instance();
  if (to.id >= 0) {
    if (ft.shouldDrop(to.id)) return false;
    int d = ft.delayMs(to.id);
    if (d > 0) std::this_thread::sleep_for(std::chrono::milliseconds(d));
  }

  bool fromPool = false;
  int fd = acquire(to, timeoutMs, fromPool);
  if (fd < 0) return false;
  bool sent = writeAll(fd, frameBytes);
  if (sent && readFrame(fd, reply)) {
    release(to, fd);
    return true;
  }
  ::close(fd);

  if (fromPool && !sent) {
    fd = connectWithTimeout(to.host, to.port, timeoutMs);
    if (fd < 0) return false;
    if (writeAll(fd, frameBytes) && readFrame(fd, reply)) {
      release(to, fd);
      return true;
    }
    ::close(fd);
  }
  return false;
}

}