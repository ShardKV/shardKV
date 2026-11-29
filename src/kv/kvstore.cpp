#include "kv/kvstore.h"

#include "common/codec.h"
#include "common/config.h"

namespace shardkv {

Reply KVStore::apply(const Op& op) {
  switch (op.type) {
    case OpType::GET: {
      auto it = map_.find(op.key);
      if (it == map_.end()) return Reply{Status::ERR_NO_KEY, ""};
      return Reply{Status::OK, it->second};
    }
    case OpType::PUT:
      map_[op.key] = op.value;
      return Reply{Status::OK, ""};
    case OpType::DEL:
      if (map_.erase(op.key) == 0) return Reply{Status::ERR_NO_KEY, ""};
      return Reply{Status::OK, ""};
  }
  return Reply{Status::ERR_BAD_REQUEST, ""};
}

std::string KVStore::serialize() const {
  Writer w;
  w.u64(map_.size());
  for (const auto& kv : map_) {
    w.str(kv.first);
    w.str(kv.second);
  }
  return w.payload();
}

void KVStore::load(const std::string& blob) {
  map_.clear();
  if (blob.empty()) return;
  Reader r(blob);
  uint64_t n = r.u64();
  for (uint64_t i = 0; i < n; i++) {
    std::string key = r.str();
    std::string value = r.str();
    map_[key] = value;
  }
}

uint64_t KVStore::stateHash() const {
  uint64_t h = 0;
  for (const auto& kv : map_) {
    std::string entry = kv.first;
    entry.push_back('\0');
    entry += kv.second;
    h ^= fnv1a(entry);
  }
  return h;
}

}
