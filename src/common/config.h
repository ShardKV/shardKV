#pragma once
#include <map>
#include <string>
#include <vector>

#include "common/types.h"

namespace shardkv {

struct NodeInfo {
  NodeAddr addr;
  int shard = 0;
  bool spare = false;
};

class Config {
 public:
  static Config fromFile(const std::string& path);
  static Config fromString(const std::string& text);

  int numShards() const { return numShards_; }
  const NodeAddr& coordinator() const { return coordinator_; }
  bool hasNode(int id) const { return nodes_.count(id) > 0; }
  const NodeInfo& node(int id) const;
  const std::map<int, NodeInfo>& nodes() const { return nodes_; }
  std::vector<int> initialChain(int shard) const;
  std::vector<int> spares(int shard) const;

  int rpcTimeoutMs() const { return intOption("rpc_timeout_ms", 500); }
  int pingIntervalMs() const { return intOption("ping_interval_ms", 100); }
  int suspectAfterMs() const { return intOption("suspect_after_ms", 1000); }
  int serverThreads() const { return intOption("server_threads", 64); }
  std::string dataDir() const { return strOption("data_dir", "/tmp/shardkv"); }
  int intOption(const std::string& name, int def) const;
  std::string strOption(const std::string& name, const std::string& def) const;

 private:
  int numShards_ = 1;
  NodeAddr coordinator_;
  std::map<int, NodeInfo> nodes_;
  std::map<int, std::vector<int>> chainOrder_;
  std::map<std::string, std::string> options_;
};

uint64_t fnv1a(const std::string& s);
inline int shardOf(const std::string& key, int numShards) {
  return static_cast<int>(fnv1a(key) % static_cast<uint64_t>(numShards));
}

}