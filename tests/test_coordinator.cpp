#include "coordinator/coordinator.h"
#include "test_framework.h"

using namespace shardkv;

static const char* kConf = R"(
shards 2
coordinator 0 hostA 21000
server 1 shard 0 hostB 21001
server 2 shard 0 hostC 21002
server 3 shard 0 hostD 21003
server 4 shard 1 hostB 21004
option suspect_after_ms 1000
)";

TEST(coord_initial_views) {
  Config cfg = Config::fromString(kConf);
  Coordinator c(cfg, 0);
  QueryReq q; q.shard = 0;
  QueryResp r = c.onQuery(q);
  CHECK_EQ(r.view.num, 1u);
  CHECK_EQ(r.view.shard, 0);
  CHECK((r.view.chain == std::vector<int>{1, 2, 3}));
  q.shard = 1;
  CHECK((c.onQuery(q).view.chain == std::vector<int>{4}));
}

TEST(coord_query_addrs_in_order) {
  Config cfg = Config::fromString(kConf);
  Coordinator c(cfg, 0);
  QueryReq q; q.shard = 0;
  QueryResp r = c.onQuery(q);
  CHECK_EQ(r.addrs.size(), 3u);
  CHECK_EQ(r.addrs[0].id, 1);
  CHECK_EQ(r.addrs[0].host, "hostB");
  CHECK_EQ(r.addrs[2].id, 3);
  CHECK_EQ(r.addrs[2].port, 21003);
}

TEST(coord_ping_returns_view) {
  Config cfg = Config::fromString(kConf);
  Coordinator c(cfg, 0);
  PingReq p; p.nodeId = 2; p.shard = 0;
  PingResp r = c.onPing(p, 100);
  CHECK_EQ(r.view.num, 1u);
  CHECK((r.view.chain == std::vector<int>{1, 2, 3}));
}

TEST(coord_suspected_timeout) {
  Config cfg = Config::fromString(kConf);
  Coordinator c(cfg, 0);
  CHECK(c.suspected(500).empty());
  std::vector<int> all = c.suspected(2000);
  CHECK_EQ(all.size(), 4u);
  PingReq p; p.shard = 0;
  for (int id : {1, 2, 3}) { p.nodeId = id; c.onPing(p, 2000); }
  p.nodeId = 4; p.shard = 1; c.onPing(p, 2000);
  CHECK(c.suspected(2500).empty());
  p.nodeId = 1; p.shard = 0; c.onPing(p, 3200);
  std::vector<int> s = c.suspected(3500);
  CHECK_EQ(s.size(), 3u);
  for (int id : s) CHECK(id != 1);
}

TEST(coord_unknown_shard) {
  Config cfg = Config::fromString(kConf);
  Coordinator c(cfg, 0);
  QueryReq q; q.shard = 7;
  QueryResp r = c.onQuery(q);
  CHECK(r.view.chain.empty());
  CHECK_EQ(r.view.num, 0u);
  CHECK(r.addrs.empty());
}

static ReconfigResp failNode(Coordinator& c, int shard, int id) {
  ReconfigReq r;
  r.shard = shard;
  r.kind = ReconfigKind::FAIL;
  r.nodeId = id;
  return c.onReconfig(r);
}

TEST(coord_reconfig_remove_head) {
  Config cfg = Config::fromString(kConf);
  Coordinator c(cfg, 0);
  ReconfigResp r = failNode(c, 0, 1);
  CHECK(r.status == Status::OK);
  CHECK_EQ(r.view.num, 2u);
  CHECK((r.view.chain == std::vector<int>{2, 3}));
  QueryReq q; q.shard = 0;
  CHECK((c.onQuery(q).view.chain == std::vector<int>{2, 3}));
}

TEST(coord_reconfig_remove_middle) {
  Config cfg = Config::fromString(kConf);
  Coordinator c(cfg, 0);
  ReconfigResp r = failNode(c, 0, 2);
  CHECK(r.status == Status::OK);
  CHECK_EQ(r.view.num, 2u);
  CHECK((r.view.chain == std::vector<int>{1, 3}));
}

TEST(coord_reconfig_remove_tail) {
  Config cfg = Config::fromString(kConf);
  Coordinator c(cfg, 0);
  ReconfigResp r = failNode(c, 0, 3);
  CHECK(r.status == Status::OK);
  CHECK_EQ(r.view.num, 2u);
  CHECK((r.view.chain == std::vector<int>{1, 2}));
  PingReq p; p.nodeId = 2; p.shard = 0;
  CHECK_EQ(c.onPing(p, 100).view.num, 2u);
}

TEST(coord_reconfig_refused) {
  Config cfg = Config::fromString(kConf);
  Coordinator c(cfg, 0);
  CHECK(failNode(c, 0, 9).status == Status::ERR_BAD_REQUEST);
  CHECK(failNode(c, 1, 4).status == Status::ERR_BAD_REQUEST);
  QueryReq q; q.shard = 0;
  CHECK_EQ(c.onQuery(q).view.num, 1u);
}

static const char* kConfSpare = R"(
shards 2
coordinator 0 hostA 21000
server 1 shard 0 hostB 21001
server 2 shard 0 hostC 21002
server 3 shard 0 hostD 21003
server 4 shard 1 hostB 21004
spare  5 shard 0 hostE 21005
)";

static ReconfigResp joinNode(Coordinator& c, int shard, int id) {
  ReconfigReq r;
  r.shard = shard;
  r.kind = ReconfigKind::JOIN;
  r.nodeId = id;
  return c.onReconfig(r);
}

TEST(coord_reconfig_join_at_tail) {
  Config cfg = Config::fromString(kConfSpare);
  Coordinator c(cfg, 0);
  CHECK(failNode(c, 0, 2).status == Status::OK);
  ReconfigResp r = joinNode(c, 0, 5);
  CHECK(r.status == Status::OK);
  CHECK_EQ(r.view.num, 3u);
  CHECK((r.view.chain == std::vector<int>{1, 3, 5}));
  r = joinNode(c, 0, 2);
  CHECK(r.status == Status::OK);
  CHECK_EQ(r.view.num, 4u);
  CHECK((r.view.chain == std::vector<int>{1, 3, 5, 2}));
}

TEST(coord_reconfig_join_refused) {
  Config cfg = Config::fromString(kConfSpare);
  Coordinator c(cfg, 0);
  CHECK(joinNode(c, 0, 1).status == Status::ERR_BAD_REQUEST);
  CHECK(joinNode(c, 0, 9).status == Status::ERR_BAD_REQUEST);
  CHECK(joinNode(c, 0, 4).status == Status::ERR_BAD_REQUEST);
  QueryReq q; q.shard = 0;
  CHECK_EQ(c.onQuery(q).view.num, 1u);
}
