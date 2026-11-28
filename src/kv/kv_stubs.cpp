//TEMPORARY stubs so the project builds

#include "kv/dedup.h"
#include "kv/kvstore.h"

namespace shardkv {

Reply KVStore::apply(const Op&) { return Reply{Status::ERR_RETRY, "KVStore not implemented"}; }
std::string KVStore::serialize() const { return ""; }
void KVStore::load(const std::string&) {}
uint64_t KVStore::stateHash() const { return 0; }

std::optional<Reply> Dedup::lookup(uint64_t, uint64_t) const { return std::nullopt; }
void Dedup::record(uint64_t, uint64_t, const Reply&) {}
std::string Dedup::serialize() const { return ""; }
void Dedup::load(const std::string&) {}

}
