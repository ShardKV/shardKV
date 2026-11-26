#include "common/config.h"
#include "test_framework.h"

using namespace shardkv;

static const char* kConf = R"(
# two shards, 3-node chain + spare for shard 0
shards 2
coordinator 0 hostA 21000
server 1 shard 0 hostB 21001   # head
server 2 shard 0 hostC 21002
server 3 shard 0 hostD 21003   # tail
spare  4 shard 0 hostD 21004
server 5 shard 1 hostB 21005
option rpc_timeout_ms 250
)";

TEST(config_parses) {
  Config c = Config::fromString(kConf);
  CHECK_EQ(c.numShards(), 2);
  CHECK_EQ(c.coordinator().port, 21000);
  CHECK((c.initialChain(0) == std::vector<int>{1, 2, 3}));
  CHECK((c.initialChain(1) == std::vector<int>{5}));
  CHECK((c.spares(0) == std::vector<int>{4}));
  CHECK_EQ(c.node(2).addr.host, "hostC");
  CHECK_EQ(c.rpcTimeoutMs(), 250);
  CHECK_EQ(c.pingIntervalMs(), 100);
}

TEST(config_errors) {
  CHECK_THROWS(Config::fromString("server 1 shard 0 h 1\n"));
  CHECK_THROWS(Config::fromString("coordinator 0 h 1\nserver 1 shard 0 h 1\n"));
  CHECK_THROWS(Config::fromString("coordinator 0 h 1\nserver 1 shard 0 h 2\nserver 1 shard 0 h 3\n"));
  CHECK_THROWS(Config::fromString("coordinator 0 h 1\nserver 1 shard 5 h 2\n"));
  CHECK_THROWS(Config::fromString("coordinator 0 h 1\nbogus line\n"));
  CHECK_THROWS(Config::fromString("shards 2\ncoordinator 0 h 1\nserver 1 shard 0 h 2\n"));
}

TEST(fnv1a_known_values) {
  CHECK_EQ(fnv1a(""), 0xcbf29ce484222325ULL);
  CHECK_EQ(fnv1a("a"), 0xaf63dc4c8601ec8cULL);
  CHECK_EQ(fnv1a("foobar"), 0x85944171f73967e8ULL);
}

TEST(shard_routing_is_stable_and_spread) {
  int counts[4] = {0, 0, 0, 0};
  for (int i = 0; i < 10000; i++) {
    std::string k = "key" + std::to_string(i);
    int s = shardOf(k, 4);
    CHECK_EQ(s, shardOf(k, 4));
    counts[s]++;
  }
  for (int c : counts) CHECK(c > 2000 && c < 3000);
}