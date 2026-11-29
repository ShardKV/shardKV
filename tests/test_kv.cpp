#include "kv/dedup.h"
#include "kv/kvstore.h"
#include "test_framework.h"

using namespace shardkv;

static Op mk(OpType t, const std::string& k, const std::string& v = "") {
  Op op;
  op.type = t;
  op.key = k;
  op.value = v;
  return op;
}

TEST(kv_put_get) {
  KVStore s;
  CHECK(s.apply(mk(OpType::PUT, "a", "1")).status == Status::OK);
  Reply r = s.apply(mk(OpType::GET, "a"));
  CHECK(r.status == Status::OK);
  CHECK_EQ(r.value, "1");
}

TEST(kv_get_missing) {
  KVStore s;
  CHECK(s.apply(mk(OpType::GET, "nope")).status == Status::ERR_NO_KEY);
}

TEST(kv_put_overwrite) {
  KVStore s;
  s.apply(mk(OpType::PUT, "a", "1"));
  s.apply(mk(OpType::PUT, "a", "2"));
  CHECK_EQ(s.apply(mk(OpType::GET, "a")).value, "2");
  CHECK_EQ(s.size(), 1u);
}

TEST(kv_del) {
  KVStore s;
  s.apply(mk(OpType::PUT, "a", "1"));
  CHECK(s.apply(mk(OpType::DEL, "a")).status == Status::OK);
  CHECK(s.apply(mk(OpType::GET, "a")).status == Status::ERR_NO_KEY);
  CHECK(s.apply(mk(OpType::DEL, "a")).status == Status::ERR_NO_KEY);
}

TEST(kv_serialize_roundtrip) {
  KVStore s;
  for (int i = 0; i < 100; i++) s.apply(mk(OpType::PUT, "k" + std::to_string(i), "v" + std::to_string(i)));
  KVStore t;
  t.load(s.serialize());
  CHECK_EQ(t.size(), s.size());
  CHECK_EQ(t.stateHash(), s.stateHash());
  CHECK_EQ(t.apply(mk(OpType::GET, "k42")).value, "v42");
  KVStore e;
  e.load("");
  CHECK_EQ(e.size(), 0u);
}

TEST(kv_hash_order_independent) {
  KVStore a, b;
  for (int i = 0; i < 50; i++) a.apply(mk(OpType::PUT, "k" + std::to_string(i), "v"));
  for (int i = 49; i >= 0; i--) b.apply(mk(OpType::PUT, "k" + std::to_string(i), "v"));
  CHECK_EQ(a.stateHash(), b.stateHash());
  CHECK_EQ(KVStore().stateHash(), 0u);
}

TEST(kv_hash_detects_change) {
  KVStore a, b;
  a.apply(mk(OpType::PUT, "x", "1"));
  b.apply(mk(OpType::PUT, "x", "2"));
  CHECK(a.stateHash() != b.stateHash());
}

TEST(dedup_new_seq) {
  Dedup d;
  CHECK(!d.lookup(7, 1).has_value());
  d.record(7, 1, Reply{Status::OK, ""});
  CHECK(!d.lookup(7, 2).has_value());
  CHECK(!d.lookup(8, 1).has_value());
}

TEST(dedup_cached_and_old) {
  Dedup d;
  d.record(7, 5, Reply{Status::ERR_NO_KEY, "x"});
  auto same = d.lookup(7, 5);
  CHECK(same.has_value());
  CHECK(same->status == Status::ERR_NO_KEY);
  CHECK_EQ(same->value, "x");
  auto old = d.lookup(7, 3);
  CHECK(old.has_value());
  CHECK(old->status == Status::OK);
  d.record(7, 4, Reply{Status::OK, "stale"});
  CHECK(d.lookup(7, 5)->status == Status::ERR_NO_KEY);
}

TEST(dedup_serialize_roundtrip) {
  Dedup d;
  d.record(1, 10, Reply{Status::OK, "a"});
  d.record(2, 20, Reply{Status::ERR_NO_KEY, ""});
  Dedup e;
  e.load(d.serialize());
  CHECK_EQ(e.lookup(1, 10)->value, "a");
  CHECK(e.lookup(2, 20)->status == Status::ERR_NO_KEY);
  CHECK(!e.lookup(1, 11).has_value());
}
