#include "client/kvclient.h"

#include <algorithm>
#include <chrono>
#include <random>
#include <thread>

namespace shardkv {

static const NodeAddr* addrOf(const QueryResp& v, int id) {
  for (const auto& a : v.addrs)
    if (a.id == id) return &a;
  return nullptr;
}

static bool final(Status s) { return s == Status::OK || s == Status::ERR_NO_KEY; }

KVClient::KVClient(const Config& cfg, uint64_t clientId) : cfg_(cfg), clientId_(clientId) {
  if (clientId_ == 0) {
    std::random_device rd;
    clientId_ = (uint64_t(rd()) << 32) | rd();
    if (clientId_ == 0) clientId_ = 1;
  }
}

Reply KVClient::put(const std::string& k, const std::string& v) { return execute(OpType::PUT, k, v); }
Reply KVClient::get(const std::string& k) { return execute(OpType::GET, k, ""); }
Reply KVClient::del(const std::string& k) { return execute(OpType::DEL, k, ""); }

bool KVClient::refreshView(int shard) {
  QueryReq q;
  q.shard = shard;
  QueryResp r;
  if (!rpc_.call(cfg_.coordinator(), q, r, cfg_.rpcTimeoutMs())) return false;
  if (r.view.chain.empty() || r.addrs.size() != r.view.chain.size()) return false;
  views_[shard] = r;
  return true;
}

Reply KVClient::execute(OpType type, const std::string& key, const std::string& value) {
  seq_++;
  Op op;
  op.clientId = clientId_;
  op.seq = seq_;
  op.type = type;
  op.key = key;
  op.value = value;

  int shard = shardOf(key, cfg_.numShards());
  int timeout = cfg_.rpcTimeoutMs();
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
  int backoffMs = 10;

  while (true) {
    if (views_.count(shard) || refreshView(shard)) {
      const QueryResp& v = views_[shard];
      const NodeAddr* head = addrOf(v, v.view.head());
      const NodeAddr* tail = addrOf(v, v.view.tail());
      ClientReq req;
      req.op = op;
      ClientResp resp;

      if (type == OpType::GET) {
        if (tail && rpc_.call(*tail, req, resp, timeout) && final(resp.reply.status)) return resp.reply;
      } else if (head && rpc_.call(*head, req, resp, timeout) && resp.reply.status == Status::ACCEPTED) {
        WaitCommitReq w;
        w.clientId = clientId_;
        w.seq = seq_;
        w.waitMs = static_cast<uint32_t>(std::max(timeout - 100, 50));
        WaitCommitResp wr;
        if (tail && rpc_.call(*tail, w, wr, timeout) && final(wr.reply.status)) return wr.reply;
      }
    }

    if (std::chrono::steady_clock::now() > deadline) return Reply{Status::ERR_RETRY, ""};
    views_.erase(shard);
    std::this_thread::sleep_for(std::chrono::milliseconds(backoffMs));
    backoffMs = std::min(backoffMs * 2, 200);
  }
}

}
