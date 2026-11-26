// Remembers the last completed request per client, so a retried request
// (same clientId and seq) returns the cached reply instead of being re-applied.
// Valid because each client thread has at most one outstanding request.


#pragma once
#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>

#include "common/types.h"

namespace shardkv {

class Dedup {
 public:
  std::optional<Reply> lookup(uint64_t clientId, uint64_t seq) const;
  void record(uint64_t clientId, uint64_t seq, const Reply& reply);
  std::string serialize() const;
  void load(const std::string& blob);

 private:
  struct Entry { uint64_t seq; Reply reply; };
  std::unordered_map<uint64_t, Entry> last_;
};

}
