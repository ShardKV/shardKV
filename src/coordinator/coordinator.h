#pragma once
#include <cstdint>
#include <map>
#include <mutex>
#include <vector>

#include "common/config.h"
#include "common/messages.h"

namespace shardkv {

class Coordinator {
 public:
  Coordinator(const Config& cfg, uint64_t startMs);
  PingResp onPing(const PingReq& req, uint64_t nowMs);
  QueryResp onQuery(const QueryReq& req) const;
  ReconfigResp onReconfig(const ReconfigReq& req);
  std::vector<int> suspected(uint64_t nowMs) const;

 private:
  std::vector<NodeAddr> addrsOf(const View& v) const;

  const Config& cfg_;
  uint64_t startMs_;
  mutable std::mutex mu_;
  std::map<int, View> views_;
  std::map<int, uint64_t> lastPingMs_;
};

}
