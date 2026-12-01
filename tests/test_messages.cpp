#include "common/messages.h"
#include "test_framework.h"

using namespace shardkv;

template <class M>
static M roundTrip(const M& m) {
  std::string bytes = pack(m, 1234);
  Frame f;
  if (!parseFrame(bytes, f)) throw TestFailure{"parseFrame failed"};
  if (f.reqId != 1234) throw TestFailure{"reqId lost"};
  return unpack<M>(f);
}

static Op sampleOp() {
  Op op;
  op.clientId = 0xFFFFFFFFFFFFFFFFULL;
  op.seq = 42;
  op.opIndex = 9000000000ULL;
  op.type = OpType::PUT;
  op.key = "user:17";
  op.value = std::string(100, 'v');
  return op;
}
static bool sameOp(const Op& a, const Op& b) {
  return a.clientId == b.clientId && a.seq == b.seq && a.opIndex == b.opIndex && a.type == b.type &&
         a.key == b.key && a.value == b.value;
}
static View sampleView() { View v; v.num = 7; v.shard = 2; v.chain = {3, 1, 4}; return v; }
static bool sameView(const View& a, const View& b) { return a.num == b.num && a.shard == b.shard && a.chain == b.chain; }

TEST(msg_echo) {
  EchoReq q; q.text = "hi";
  CHECK_EQ(roundTrip(q).text, "hi");
  EchoResp p; p.nodeId = 5; p.text = "hi";
  auto p2 = roundTrip(p);
  CHECK_EQ(p2.nodeId, 5); CHECK_EQ(p2.text, "hi");
}

TEST(msg_ping) {
  PingReq q; q.nodeId = 3; q.shard = 1; q.viewNum = 9; q.lastApplied = 123;
  auto q2 = roundTrip(q);
  CHECK_EQ(q2.nodeId, 3); CHECK_EQ(q2.shard, 1); CHECK_EQ(q2.viewNum, 9u); CHECK_EQ(q2.lastApplied, 123u);
  PingResp p; p.view = sampleView();
  CHECK(sameView(roundTrip(p).view, p.view));
}

TEST(msg_query) {
  QueryReq q; q.shard = 3;
  CHECK_EQ(roundTrip(q).shard, 3);
  QueryResp p; p.view = sampleView();
  p.addrs = {NodeAddr{3, "linux-071", 21001}, NodeAddr{1, "linux-072", 21002}};
  auto p2 = roundTrip(p);
  CHECK(sameView(p2.view, p.view));
  CHECK_EQ(p2.addrs.size(), 2u);
  CHECK_EQ(p2.addrs[1].host, "linux-072");
  CHECK_EQ(p2.addrs[1].port, 21002);
}

TEST(msg_reconfig) {
  ReconfigReq q; q.shard = 1; q.kind = ReconfigKind::JOIN; q.nodeId = 9;
  auto q2 = roundTrip(q);
  CHECK_EQ(q2.shard, 1); CHECK(q2.kind == ReconfigKind::JOIN); CHECK_EQ(q2.nodeId, 9);
  ReconfigResp p; p.status = Status::ERR_RETRY; p.view = sampleView();
  auto p2 = roundTrip(p);
  CHECK(p2.status == Status::ERR_RETRY); CHECK(sameView(p2.view, p.view));
}

TEST(msg_new_view) {
  NewViewReq q; q.view = sampleView(); q.addrs = {NodeAddr{4, "h", 1}};
  auto q2 = roundTrip(q);
  CHECK(sameView(q2.view, q.view)); CHECK_EQ(q2.addrs[0].id, 4);
  NewViewResp p; p.status = Status::OK; p.lastApplied = 55;
  CHECK_EQ(roundTrip(p).lastApplied, 55u);
}

TEST(msg_client) {
  ClientReq q; q.op = sampleOp();
  CHECK(sameOp(roundTrip(q).op, q.op));
  ClientResp p; p.reply = Reply{Status::ERR_NO_KEY, "none"};
  auto p2 = roundTrip(p);
  CHECK(p2.reply.status == Status::ERR_NO_KEY); CHECK_EQ(p2.reply.value, "none");
}

TEST(msg_wait_commit) {
  WaitCommitReq q; q.clientId = 0xFFFFFFFFFFFFFFFFULL; q.seq = 42; q.waitMs = 400;
  auto q2 = roundTrip(q);
  CHECK_EQ(q2.clientId, 0xFFFFFFFFFFFFFFFFULL); CHECK_EQ(q2.seq, 42u); CHECK_EQ(q2.waitMs, 400u);
  WaitCommitResp p; p.reply = Reply{Status::ACCEPTED, "v"};
  auto p2 = roundTrip(p);
  CHECK(p2.reply.status == Status::ACCEPTED); CHECK_EQ(p2.reply.value, "v");
}

TEST(msg_forward_ack) {
  ForwardReq q; q.viewNum = 3; q.op = sampleOp();
  auto q2 = roundTrip(q);
  CHECK_EQ(q2.viewNum, 3u); CHECK(sameOp(q2.op, q.op));
  ForwardResp p; p.status = Status::ERR_STALE_VIEW;
  CHECK(roundTrip(p).status == Status::ERR_STALE_VIEW);
  AckReq a; a.viewNum = 3; a.opIndex = 99;
  auto a2 = roundTrip(a);
  CHECK_EQ(a2.viewNum, 3u); CHECK_EQ(a2.opIndex, 99u);
  CHECK(roundTrip(AckResp{}).status == Status::OK);
}

TEST(msg_transfer) {
  TransferReq q; q.viewNum = 4; q.lastApplied = 1000; q.kvBlob = std::string(1 << 20, 'k'); q.dedupBlob = "dd"; q.logHash = 99;
  auto q2 = roundTrip(q);
  CHECK_EQ(q2.lastApplied, 1000u); CHECK_EQ(q2.kvBlob.size(), (size_t)(1 << 20)); CHECK_EQ(q2.dedupBlob, "dd"); CHECK_EQ(q2.logHash, 99u);
  CHECK(roundTrip(TransferResp{}).status == Status::OK);
}

TEST(msg_control_dump) {
  ControlReq q; q.action = ControlAction::DELAY; q.peerId = 2; q.value = 250;
  auto q2 = roundTrip(q);
  CHECK(q2.action == ControlAction::DELAY); CHECK_EQ(q2.peerId, 2); CHECK_EQ(q2.value, 250u);
  roundTrip(DumpReq{});
  DumpResp d; d.nodeId = 1; d.viewNum = 2; d.lastApplied = 3; d.stateHash = 0xABCDEF; d.numKeys = 10; d.logHash = 77; d.pendingCount = 3;
  auto d2 = roundTrip(d);
  CHECK_EQ(d2.stateHash, 0xABCDEFu); CHECK_EQ(d2.numKeys, 10u); CHECK_EQ(d2.logHash, 77u); CHECK_EQ(d2.pendingCount, 3u);
}

TEST(msg_wrong_type_throws) {
  std::string bytes = pack(EchoReq{}, 1);
  Frame f;
  CHECK(parseFrame(bytes, f));
  CHECK_THROWS(unpack<PingReq>(f));
}
