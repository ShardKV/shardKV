#pragma once
#include <cstdint>
#include <map>
#include <string>

#include "common/config.h"
#include "common/types.h"
#include "transport/rpc_client.h"

namespace shardkv {

class KVClient {
 public:
  explicit KVClient(const Config& cfg, uint64_t clientId = 0);
  Reply put(const std::string& key, const std::string& value);
  Reply get(const std::string& key);
  Reply del(const std::string& key);
  uint64_t clientId() const { return clientId_; }
  uint64_t lastSeq() const { return seq_; }

 private:
  Reply execute(OpType type, const std::string& key, const std::string& value);
  bool refreshView(int shard);

  const Config& cfg_;
  uint64_t clientId_;
  uint64_t seq_ = 0;
  RpcClient rpc_;
  std::map<int, QueryResp> views_;
};

}
