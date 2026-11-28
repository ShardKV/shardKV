#pragma once
#include <condition_variable>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <utility>

#include "common/types.h"

namespace shardkv {

// Lets the tail's WaitCommit handler block until a given (clientId, seq) is applied.
//
// Protocol (no lost wake-ups, because add() and notify() both run under the node's lock):
//   tail onWaitCommit:  lock node; if dedup has (cid, seq) -> return that reply;
//                       waiters.add(cid, seq); unlock node;
//                       r = waiters.wait(cid, seq, req.waitMs);  nullopt -> ERR_RETRY
//   tail, right after applying an op (still holding the node lock):
//                       waiters.notify(op.clientId, op.seq, reply);
//   node stops being tail (new view):  waiters.failAll();
// CommitWaiters never takes the node's lock, so there is no lock-order problem.
class CommitWaiters {
 public:
  void add(uint64_t clientId, uint64_t seq);
  std::optional<Reply> wait(uint64_t clientId, uint64_t seq, int timeoutMs);
  void notify(uint64_t clientId, uint64_t seq, const Reply& reply);
  void failAll();

 private:
  struct Slot { int waiters = 0; bool done = false; bool failed = false; Reply reply; };
  std::mutex mu_;
  std::condition_variable cv_;
  std::map<std::pair<uint64_t, uint64_t>, Slot> slots_;
};

}
