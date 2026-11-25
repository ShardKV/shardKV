#pragma once
#include <cstdint>
#include <string>
#include <vector>

namespace shardkv {

enum class OpType : uint8_t { GET = 1, PUT = 2, DEL = 3 };

enum class Status : uint8_t {
  OK = 0,
  ERR_NO_KEY = 1,
  ERR_WRONG_SERVER = 2,
  ERR_RETRY = 3,
  ERR_STALE_VIEW = 4,
  ERR_BAD_REQUEST = 5,
  ACCEPTED = 6
};

const char* statusName(Status s);
const char* opName(OpType t);

struct Op {
  uint64_t clientId = 0;
  uint64_t seq = 0;
  uint64_t opIndex = 0;
  OpType type = OpType::GET;
  std::string key;
  std::string value;
};

struct Reply {
  Status status = Status::OK;
  std::string value;
};

struct NodeAddr {
  int id = -1;
  std::string host;
  uint16_t port = 0;
};

struct View {
  uint64_t num = 0;
  int shard = 0;
  std::vector<int> chain;

  bool empty() const { return chain.empty(); }
  int head() const { return chain.empty() ? -1 : chain.front(); }
  int tail() const { return chain.empty() ? -1 : chain.back(); }
  int indexOf(int node) const {
    for (size_t i = 0; i < chain.size(); i++) if (chain[i] == node) return (int)i;
    return -1;
  }
  int successorOf(int node) const {
    int i = indexOf(node);
    return (i < 0 || i + 1 >= (int)chain.size()) ? -1 : chain[i + 1];
  }
  int predecessorOf(int node) const {
    int i = indexOf(node);
    return (i <= 0) ? -1 : chain[i - 1];
  }
};

}  // namespace shardkv
