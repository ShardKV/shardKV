#pragma once
#include <atomic>
#include <map>
#include <mutex>
#include <string>
#include <vector>

#include "common/codec.h"
#include "common/messages.h"
#include "common/types.h"

namespace shardkv {

class RpcClient {
 public:
  RpcClient() = default;
  ~RpcClient();
  RpcClient(const RpcClient&) = delete;
  RpcClient& operator=(const RpcClient&) = delete;

  bool callRaw(const NodeAddr& to, const std::string& frameBytes, int timeoutMs, Frame& reply);

  template <class Req, class Resp>
  bool call(const NodeAddr& to, const Req& req, Resp& resp, int timeoutMs) {
    uint64_t id = nextReqId_.fetch_add(1);
    Frame f;
    if (!callRaw(to, pack(req, id), timeoutMs, f)) return false;
    if (f.reqId != id || f.type != Resp::kType) return false;
    try {
      resp = unpack<Resp>(f);
    } catch (const CodecError&) {
      return false;
    }
    return true;
  }

  void closeAll();

 private:
  int acquire(const NodeAddr& to, int timeoutMs, bool& fromPool);
  void release(const NodeAddr& to, int fd);
  static std::string key(const NodeAddr& a) { return a.host + ":" + std::to_string(a.port); }

  std::mutex mu_;
  std::map<std::string, std::vector<int>> idle_;
  std::atomic<uint64_t> nextReqId_{1};
};

int connectWithTimeout(const std::string& host, uint16_t port, int timeoutMs);
void configureSocket(int fd, int timeoutMs);

}