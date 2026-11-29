#include "coordinator/coordinator.h"

namespace shardkv {

Coordinator::Coordinator(const Config& cfg, uint64_t startMs) : cfg_(cfg), startMs_(startMs) {
  for (int s = 0; s < cfg.numShards(); s++) {
    View v;
    v.num = 1;
    v.shard = s;
    v.chain = cfg.initialChain(s);
    views_[s] = v;
  }
}

std::vector<NodeAddr> Coordinator::addrsOf(const View& v) const {
  std::vector<NodeAddr> out;
  for (int id : v.chain) out.push_back(cfg_.node(id).addr);
  return out;
}

PingResp Coordinator::onPing(const PingReq& req, uint64_t nowMs) {
  std::lock_guard<std::mutex> g(mu_);
  lastPingMs_[req.nodeId] = nowMs;
  PingResp resp;
  auto it = views_.find(req.shard);
  if (it != views_.end()) resp.view = it->second;
  return resp;
}

QueryResp Coordinator::onQuery(const QueryReq& req) const {
  std::lock_guard<std::mutex> g(mu_);
  QueryResp resp;
  resp.view.shard = req.shard;
  auto it = views_.find(req.shard);
  if (it == views_.end()) return resp;
  resp.view = it->second;
  resp.addrs = addrsOf(it->second);
  return resp;
}

ReconfigResp Coordinator::onReconfig(const ReconfigReq& req) {
  std::lock_guard<std::mutex> g(mu_);
  ReconfigResp resp;
  resp.status = Status::ERR_RETRY;
  auto it = views_.find(req.shard);
  if (it != views_.end()) resp.view = it->second;
  return resp;
}

std::vector<int> Coordinator::suspected(uint64_t nowMs) const {
  std::lock_guard<std::mutex> g(mu_);
  std::vector<int> out;
  uint64_t limit = static_cast<uint64_t>(cfg_.suspectAfterMs());
  for (const auto& sv : views_) {
    for (int id : sv.second.chain) {
      auto it = lastPingMs_.find(id);
      uint64_t last = (it == lastPingMs_.end()) ? startMs_ : it->second;
      if (nowMs > last && nowMs - last > limit) out.push_back(id);
    }
  }
  return out;
}

}
