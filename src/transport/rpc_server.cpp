#include "transport/rpc_server.h"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdexcept>
#include <sys/socket.h>
#include <unistd.h>

#include "common/log.h"
#include "transport/rpc_client.h"

namespace shardkv {

RpcServer::RpcServer(uint16_t port, int numWorkers, int ioTimeoutMs)
    : port_(port), numWorkers_(numWorkers), ioTimeoutMs_(ioTimeoutMs) {}

RpcServer::~RpcServer() { stop(); }

void RpcServer::on(MsgType type, Handler h) { handlers_[type] = std::move(h); }

void RpcServer::start() {
  listenFd_ = ::socket(AF_INET, SOCK_STREAM, 0);
  if (listenFd_ < 0) throw std::runtime_error("socket() failed");
  int one = 1;
  setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons(port_);
  if (::bind(listenFd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0)
    throw std::runtime_error("bind() failed on port " + std::to_string(port_) + ": " + std::strerror(errno));
  if (::listen(listenFd_, 256) < 0) throw std::runtime_error("listen() failed");
  fcntl(listenFd_, F_SETFL, fcntl(listenFd_, F_GETFL, 0) | O_NONBLOCK);

  socklen_t len = sizeof(addr);
  getsockname(listenFd_, reinterpret_cast<sockaddr*>(&addr), &len);
  port_ = ntohs(addr.sin_port);

  if (::pipe(wakePipe_) < 0) throw std::runtime_error("pipe() failed");
  fcntl(wakePipe_[0], F_SETFL, O_NONBLOCK);
  fcntl(wakePipe_[1], F_SETFL, O_NONBLOCK);

  running_ = true;
  poller_ = std::thread(&RpcServer::pollerLoop, this);
  for (int i = 0; i < numWorkers_; i++) workers_.emplace_back(&RpcServer::workerLoop, this);
}

void RpcServer::stop() {
  if (!running_.exchange(false)) return;
  wake();
  jobCv_.notify_all();
  if (poller_.joinable()) poller_.join();
  for (auto& t : workers_) if (t.joinable()) t.join();
  workers_.clear();
  std::lock_guard<std::mutex> g(mu_);
  for (int fd : idle_) ::close(fd);
  for (int fd : returned_) ::close(fd);
  for (int fd : jobs_) ::close(fd);
  idle_.clear(); returned_.clear(); jobs_.clear();
  if (listenFd_ >= 0) ::close(listenFd_);
  if (wakePipe_[0] >= 0) ::close(wakePipe_[0]);
  if (wakePipe_[1] >= 0) ::close(wakePipe_[1]);
  listenFd_ = wakePipe_[0] = wakePipe_[1] = -1;
}

void RpcServer::wake() {
  if (wakePipe_[1] >= 0) {
    char c = 1;
    ssize_t r = ::write(wakePipe_[1], &c, 1);
    (void)r;
  }
}

void RpcServer::returnToPoller(int fd) {
  {
    std::lock_guard<std::mutex> g(mu_);
    returned_.push_back(fd);
  }
  wake();
}

void RpcServer::pollerLoop() {
  std::vector<pollfd> fds;
  while (running_) {
    {
      std::lock_guard<std::mutex> g(mu_);
      idle_.insert(idle_.end(), returned_.begin(), returned_.end());
      returned_.clear();
    }
    fds.clear();
    fds.push_back({listenFd_, POLLIN, 0});
    fds.push_back({wakePipe_[0], POLLIN, 0});
    for (int fd : idle_) fds.push_back({fd, POLLIN, 0});

    int n = ::poll(fds.data(), fds.size(), 1000);
    if (n < 0) {
      if (errno == EINTR) continue;
      LOG("rpc_server: poll error: %s", std::strerror(errno));
      continue;
    }
    if (!running_) break;

    if (fds[1].revents & POLLIN) {
      char buf[64];
      while (::read(wakePipe_[0], buf, sizeof(buf)) > 0) {}
    }
    if (fds[0].revents & POLLIN) {
      while (true) {
        int c = ::accept4(listenFd_, nullptr, nullptr, SOCK_NONBLOCK);
        if (c < 0) break;
        fcntl(c, F_SETFL, fcntl(c, F_GETFL, 0) & ~O_NONBLOCK);
        configureSocket(c, ioTimeoutMs_);
        std::lock_guard<std::mutex> g(mu_);
        idle_.push_back(c);
      }
    }

    std::vector<int> ready;
    for (size_t i = 2; i < fds.size(); i++)
      if (fds[i].revents & (POLLIN | POLLHUP | POLLERR)) ready.push_back(fds[i].fd);
    if (!ready.empty()) {
      std::lock_guard<std::mutex> g(mu_);
      for (int fd : ready) {
        for (size_t j = 0; j < idle_.size(); j++)
          if (idle_[j] == fd) { idle_[j] = idle_.back(); idle_.pop_back(); break; }
        jobs_.push_back(fd);
      }
      for (size_t i = 0; i < ready.size(); i++) jobCv_.notify_one();
    }
  }
}

void RpcServer::workerLoop() {
  while (true) {
    int fd;
    {
      std::unique_lock<std::mutex> lk(mu_);
      jobCv_.wait(lk, [&] { return !jobs_.empty() || !running_; });
      if (!running_) return;
      fd = jobs_.front();
      jobs_.pop_front();
    }

    Frame req;
    if (!readFrame(fd, req)) {
      ::close(fd);
      continue;
    }

    std::string reply;
    auto it = handlers_.find(req.type);
    if (it == handlers_.end()) {
      LOG("rpc_server: no handler for %s, closing connection", msgTypeName(req.type));
    } else {
      try {
        reply = it->second(req);
      } catch (const std::exception& e) {
        LOG("rpc_server: handler for %s threw: %s", msgTypeName(req.type), e.what());
        reply.clear();
      }
    }

    if (reply.empty() || !writeAll(fd, reply)) {
      ::close(fd);
      continue;
    }
    returnToPoller(fd);
  }
}

}
