#include "common/messages.h"

namespace shardkv {

void encodeOp(Writer& w, const Op& op) {
  w.u64(op.clientId);
  w.u64(op.seq);
  w.u64(op.opIndex);
  w.u8(static_cast<uint8_t>(op.type));
  w.str(op.key);
  w.str(op.value);
}
Op decodeOp(Reader& r) {
  Op op;
  op.clientId = r.u64();
  op.seq = r.u64();
  op.opIndex = r.u64();
  op.type = static_cast<OpType>(r.u8());
  op.key = r.str();
  op.value = r.str();
  return op;
}

void encodeReply(Writer& w, const Reply& rep) {
  w.u8(static_cast<uint8_t>(rep.status));
  w.str(rep.value);
}
Reply decodeReply(Reader& r) {
  Reply rep;
  rep.status = static_cast<Status>(r.u8());
  rep.value = r.str();
  return rep;
}

void encodeView(Writer& w, const View& v) {
  w.u64(v.num);
  w.i32(v.shard);
  w.u32(static_cast<uint32_t>(v.chain.size()));
  for (int id : v.chain) w.i32(id);
}
View decodeView(Reader& r) {
  View v;
  v.num = r.u64();
  v.shard = r.i32();
  uint32_t n = r.u32();
  if (n > 1024) throw CodecError("chain too long");
  v.chain.resize(n);
  for (uint32_t i = 0; i < n; i++) v.chain[i] = r.i32();
  return v;
}

void encodeAddr(Writer& w, const NodeAddr& a) {
  w.i32(a.id);
  w.str(a.host);
  w.u16(a.port);
}
NodeAddr decodeAddr(Reader& r) {
  NodeAddr a;
  a.id = r.i32();
  a.host = r.str();
  a.port = r.u16();
  return a;
}

static void encodeAddrs(Writer& w, const std::vector<NodeAddr>& v) {
  w.u32(static_cast<uint32_t>(v.size()));
  for (const auto& a : v) encodeAddr(w, a);
}
static std::vector<NodeAddr> decodeAddrs(Reader& r) {
  uint32_t n = r.u32();
  if (n > 1024) throw CodecError("too many addresses");
  std::vector<NodeAddr> v;
  v.reserve(n);
  for (uint32_t i = 0; i < n; i++) v.push_back(decodeAddr(r));
  return v;
}

void EchoReq::encode(Writer& w) const { w.str(text); }
EchoReq EchoReq::decode(Reader& r) { EchoReq m; m.text = r.str(); return m; }
void EchoResp::encode(Writer& w) const { w.i32(nodeId); w.str(text); }
EchoResp EchoResp::decode(Reader& r) { EchoResp m; m.nodeId = r.i32(); m.text = r.str(); return m; }

void PingReq::encode(Writer& w) const { w.i32(nodeId); w.i32(shard); w.u64(viewNum); w.u64(lastApplied); }
PingReq PingReq::decode(Reader& r) {
  PingReq m; m.nodeId = r.i32(); m.shard = r.i32(); m.viewNum = r.u64(); m.lastApplied = r.u64();
  return m;
}
void PingResp::encode(Writer& w) const { encodeView(w, view); }
PingResp PingResp::decode(Reader& r) { PingResp m; m.view = decodeView(r); return m; }

void QueryReq::encode(Writer& w) const { w.i32(shard); }
QueryReq QueryReq::decode(Reader& r) { QueryReq m; m.shard = r.i32(); return m; }
void QueryResp::encode(Writer& w) const { encodeView(w, view); encodeAddrs(w, addrs); }
QueryResp QueryResp::decode(Reader& r) {
  QueryResp m; m.view = decodeView(r); m.addrs = decodeAddrs(r); return m;
}

void ReconfigReq::encode(Writer& w) const { w.i32(shard); w.u8(static_cast<uint8_t>(kind)); w.i32(nodeId); }
ReconfigReq ReconfigReq::decode(Reader& r) {
  ReconfigReq m; m.shard = r.i32(); m.kind = static_cast<ReconfigKind>(r.u8()); m.nodeId = r.i32();
  return m;
}
void ReconfigResp::encode(Writer& w) const { w.u8(static_cast<uint8_t>(status)); encodeView(w, view); }
ReconfigResp ReconfigResp::decode(Reader& r) {
  ReconfigResp m; m.status = static_cast<Status>(r.u8()); m.view = decodeView(r); return m;
}

void NewViewReq::encode(Writer& w) const { encodeView(w, view); encodeAddrs(w, addrs); }
NewViewReq NewViewReq::decode(Reader& r) {
  NewViewReq m; m.view = decodeView(r); m.addrs = decodeAddrs(r); return m;
}
void NewViewResp::encode(Writer& w) const { w.u8(static_cast<uint8_t>(status)); w.u64(lastApplied); }
NewViewResp NewViewResp::decode(Reader& r) {
  NewViewResp m; m.status = static_cast<Status>(r.u8()); m.lastApplied = r.u64(); return m;
}

void ClientReq::encode(Writer& w) const { encodeOp(w, op); }
ClientReq ClientReq::decode(Reader& r) { ClientReq m; m.op = decodeOp(r); return m; }
void ClientResp::encode(Writer& w) const { encodeReply(w, reply); }
ClientResp ClientResp::decode(Reader& r) { ClientResp m; m.reply = decodeReply(r); return m; }

void WaitCommitReq::encode(Writer& w) const { w.u64(clientId); w.u64(seq); w.u32(waitMs); }
WaitCommitReq WaitCommitReq::decode(Reader& r) {
  WaitCommitReq m; m.clientId = r.u64(); m.seq = r.u64(); m.waitMs = r.u32(); return m;
}
void WaitCommitResp::encode(Writer& w) const { encodeReply(w, reply); }
WaitCommitResp WaitCommitResp::decode(Reader& r) { WaitCommitResp m; m.reply = decodeReply(r); return m; }

void ForwardReq::encode(Writer& w) const { w.u64(viewNum); encodeOp(w, op); }
ForwardReq ForwardReq::decode(Reader& r) { ForwardReq m; m.viewNum = r.u64(); m.op = decodeOp(r); return m; }
void ForwardResp::encode(Writer& w) const { w.u8(static_cast<uint8_t>(status)); }
ForwardResp ForwardResp::decode(Reader& r) { ForwardResp m; m.status = static_cast<Status>(r.u8()); return m; }

void AckReq::encode(Writer& w) const { w.u64(viewNum); w.u64(opIndex); }
AckReq AckReq::decode(Reader& r) { AckReq m; m.viewNum = r.u64(); m.opIndex = r.u64(); return m; }
void AckResp::encode(Writer& w) const { w.u8(static_cast<uint8_t>(status)); }
AckResp AckResp::decode(Reader& r) { AckResp m; m.status = static_cast<Status>(r.u8()); return m; }

void TransferReq::encode(Writer& w) const { w.u64(viewNum); w.u64(lastApplied); w.str(kvBlob); w.str(dedupBlob); w.u64(logHash); }
TransferReq TransferReq::decode(Reader& r) {
  TransferReq m; m.viewNum = r.u64(); m.lastApplied = r.u64(); m.kvBlob = r.str(); m.dedupBlob = r.str(); m.logHash = r.u64();
  return m;
}
void TransferResp::encode(Writer& w) const { w.u8(static_cast<uint8_t>(status)); }
TransferResp TransferResp::decode(Reader& r) { TransferResp m; m.status = static_cast<Status>(r.u8()); return m; }

void ControlReq::encode(Writer& w) const { w.u8(static_cast<uint8_t>(action)); w.i32(peerId); w.u32(value); }
ControlReq ControlReq::decode(Reader& r) {
  ControlReq m; m.action = static_cast<ControlAction>(r.u8()); m.peerId = r.i32(); m.value = r.u32();
  return m;
}
void ControlResp::encode(Writer& w) const { w.u8(static_cast<uint8_t>(status)); }
ControlResp ControlResp::decode(Reader& r) { ControlResp m; m.status = static_cast<Status>(r.u8()); return m; }

void DumpResp::encode(Writer& w) const {
  w.i32(nodeId); w.u64(viewNum); w.u64(lastApplied); w.u64(stateHash); w.u64(numKeys); w.u64(logHash); w.u64(pendingCount);
}
DumpResp DumpResp::decode(Reader& r) {
  DumpResp m; m.nodeId = r.i32(); m.viewNum = r.u64(); m.lastApplied = r.u64();
  m.stateHash = r.u64(); m.numKeys = r.u64(); m.logHash = r.u64(); m.pendingCount = r.u64();
  return m;
}

}
