#include "server/commit_waiters.h"

namespace shardkv {

void CommitWaiters::add(uint64_t, uint64_t) {}
std::optional<Reply> CommitWaiters::wait(uint64_t, uint64_t, int) { return std::nullopt; }
void CommitWaiters::notify(uint64_t, uint64_t, const Reply&) {}
void CommitWaiters::failAll() {}

}
