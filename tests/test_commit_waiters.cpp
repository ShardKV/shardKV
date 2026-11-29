#include <atomic>
#include <chrono>
#include <thread>

#include "server/commit_waiters.h"
#include "test_framework.h"

using namespace shardkv;
using Clock = std::chrono::steady_clock;

static long msSince(Clock::time_point t0) {
  return (long)std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count();
}

TEST(waiter_notify_wakes) {
  CommitWaiters w;
  w.add(1, 1);
  std::thread t([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    w.notify(1, 1, Reply{Status::OK, "done"});
  });
  auto r = w.wait(1, 1, 2000);
  t.join();
  CHECK(r.has_value());
  CHECK(r->status == Status::OK);
  CHECK_EQ(r->value, "done");
}

TEST(waiter_timeout) {
  CommitWaiters w;
  w.add(1, 1);
  auto t0 = Clock::now();
  auto r = w.wait(1, 1, 100);
  CHECK(!r.has_value());
  CHECK(msSince(t0) >= 90);
}

TEST(waiter_two_waiters) {
  CommitWaiters w;
  w.add(2, 5);
  w.add(2, 5);
  std::atomic<int> got{0};
  auto waiter = [&] { if (w.wait(2, 5, 2000)) got++; };
  std::thread a(waiter), b(waiter);
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  w.notify(2, 5, Reply{Status::OK, ""});
  a.join();
  b.join();
  CHECK_EQ(got.load(), 2);
}

TEST(waiter_fail_all) {
  CommitWaiters w;
  w.add(3, 1);
  std::thread t([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    w.failAll();
  });
  auto t0 = Clock::now();
  auto r = w.wait(3, 1, 2000);
  t.join();
  CHECK(!r.has_value());
  CHECK(msSince(t0) < 1000);
}

TEST(waiter_notify_without_waiter) {
  CommitWaiters w;
  w.notify(4, 1, Reply{Status::OK, "early"});
  w.add(4, 1);
  CHECK(!w.wait(4, 1, 50).has_value());
}
