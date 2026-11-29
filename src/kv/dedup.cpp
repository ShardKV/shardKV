#include "kv/dedup.h"

#include "common/codec.h"

namespace shardkv {

std::optional<Reply> Dedup::lookup(uint64_t clientId, uint64_t seq) const {
  auto it = last_.find(clientId);
  if (it == last_.end() || seq > it->second.seq) return std::nullopt;
  if (seq == it->second.seq) return it->second.reply;
  return Reply{Status::OK, ""};
}

void Dedup::record(uint64_t clientId, uint64_t seq, const Reply& reply) {
  auto it = last_.find(clientId);
  if (it != last_.end() && seq < it->second.seq) return;
  last_[clientId] = Entry{seq, reply};
}

std::string Dedup::serialize() const {
  Writer w;
  w.u64(last_.size());
  for (const auto& kv : last_) {
    w.u64(kv.first);
    w.u64(kv.second.seq);
    w.u8(static_cast<uint8_t>(kv.second.reply.status));
    w.str(kv.second.reply.value);
  }
  return w.payload();
}

void Dedup::load(const std::string& blob) {
  last_.clear();
  if (blob.empty()) return;
  Reader r(blob);
  uint64_t n = r.u64();
  for (uint64_t i = 0; i < n; i++) {
    uint64_t clientId = r.u64();
    Entry e;
    e.seq = r.u64();
    e.reply.status = static_cast<Status>(r.u8());
    e.reply.value = r.str();
    last_[clientId] = e;
  }
}

}
