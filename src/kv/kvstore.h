#pragma once
#include <cstdint>
#include <string>
#include <unordered_map>

#include "common/types.h"

namespace shardkv {

class KVStore {
 public:
 // GET -> value or ERR_NO_KEY. PUT -> OK. DEL -> OK or ERR_NO_KEY.
  Reply apply(const Op& op);
  std::string serialize() const;
  void load(const std::string& blob);
  uint64_t stateHash() const;
  size_t size() const { return map_.size(); }

 private:
  std::unordered_map<std::string, std::string> map_;
};

}
