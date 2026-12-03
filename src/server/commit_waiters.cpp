#include "server/commit_waiters.h"

#include <chrono>

namespace shardkv {

void CommitWaiters::add(uint64_t clientId, uint64_t seq) {
  std::lock_guard<std::mutex> g(mu_);
  slots_[{clientId, seq}].waiters++;
}

std::optional<Reply> CommitWaiters::wait(uint64_t clientId, uint64_t seq, int timeoutMs) {
  std::unique_lock<std::mutex> lk(mu_);
  auto it = slots_.find({clientId, seq});
  if (it == slots_.end()) return std::nullopt;
  bool woke = it->second.cv.wait_for(lk, std::chrono::milliseconds(timeoutMs),
                           [&] { return it->second.done || it->second.failed; });
  std::optional<Reply> out;
  if (woke && it->second.done) out = it->second.reply;
  if (--it->second.waiters == 0) slots_.erase(it);
  return out;
}

void CommitWaiters::notify(uint64_t clientId, uint64_t seq, const Reply& reply) {
  std::lock_guard<std::mutex> g(mu_);
  auto it = slots_.find({clientId, seq});
  if (it == slots_.end()) return;
  it->second.done = true;
  it->second.reply = reply;
  it->second.cv.notify_all();
}

void CommitWaiters::failAll() {
  std::lock_guard<std::mutex> g(mu_);
  for (auto& s : slots_) {
    s.second.failed = true;
    s.second.cv.notify_all();
  }
}

}
