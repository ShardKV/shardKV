#pragma once
#include <atomic>
#include <condition_variable>
#include <deque>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common/codec.h"
#include "common/messages.h"

namespace shardkv {

class RpcServer {
 public:
  using Handler = std::function<std::string(const Frame&)>;

  RpcServer(uint16_t port, int numWorkers, int ioTimeoutMs = 5000);
  ~RpcServer();
  RpcServer(const RpcServer&) = delete;
  RpcServer& operator=(const RpcServer&) = delete;

  void on(MsgType type, Handler h);

  template <class Req, class Resp, class F>
  void handle(F fn) {
    on(Req::kType, [fn](const Frame& f) -> std::string {
      Req req = unpack<Req>(f);
      Resp resp = fn(req);
      return pack(resp, f.reqId);
    });
  }

  void start();
  void stop();
  uint16_t port() const { return port_; }

 private:
  void pollerLoop();
  void workerLoop();
  void returnToPoller(int fd);
  void wake();

  uint16_t port_;
  int numWorkers_;
  int ioTimeoutMs_;
  int listenFd_ = -1;
  int wakePipe_[2] = {-1, -1};
  std::atomic<bool> running_{false};

  std::map<MsgType, Handler> handlers_;

  std::mutex mu_;
  std::condition_variable jobCv_;
  std::vector<int> idle_;
  std::vector<int> returned_;
  std::deque<int> jobs_;

  std::thread poller_;
  std::vector<std::thread> workers_;
};

}
