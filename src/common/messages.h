#pragma once
#include <vector>

#include "common/codec.h"
#include "common/types.h"

namespace shardkv {

void encodeOp(Writer& w, const Op& op);
Op decodeOp(Reader& r);
void encodeReply(Writer& w, const Reply& rep);
Reply decodeReply(Reader& r);
void encodeView(Writer& w, const View& v);
View decodeView(Reader& r);
void encodeAddr(Writer& w, const NodeAddr& a);
NodeAddr decodeAddr(Reader& r);

struct EchoReq {
  static constexpr MsgType kType = MsgType::ECHO_REQ;
  std::string text;
  void encode(Writer& w) const;
  static EchoReq decode(Reader& r);
};
struct EchoResp {
  static constexpr MsgType kType = MsgType::ECHO_RESP;
  int32_t nodeId = -1;
  std::string text;
  void encode(Writer& w) const;
  static EchoResp decode(Reader& r);
};

struct PingReq {
  static constexpr MsgType kType = MsgType::PING_REQ;
  int32_t nodeId = -1;
  int32_t shard = 0;
  uint64_t viewNum = 0;
  uint64_t lastApplied = 0;
  void encode(Writer& w) const;
  static PingReq decode(Reader& r);
};
struct PingResp {
  static constexpr MsgType kType = MsgType::PING_RESP;
  View view;
  void encode(Writer& w) const;
  static PingResp decode(Reader& r);
};

struct QueryReq {
  static constexpr MsgType kType = MsgType::QUERY_REQ;
  int32_t shard = 0;
  void encode(Writer& w) const;
  static QueryReq decode(Reader& r);
};
struct QueryResp {
  static constexpr MsgType kType = MsgType::QUERY_RESP;
  View view;
  std::vector<NodeAddr> addrs;
  void encode(Writer& w) const;
  static QueryResp decode(Reader& r);
};

enum class ReconfigKind : uint8_t { FAIL = 1, JOIN = 2 };
struct ReconfigReq {
  static constexpr MsgType kType = MsgType::RECONFIG_REQ;
  int32_t shard = 0;
  ReconfigKind kind = ReconfigKind::FAIL;
  int32_t nodeId = -1;
  void encode(Writer& w) const;
  static ReconfigReq decode(Reader& r);
};
struct ReconfigResp {
  static constexpr MsgType kType = MsgType::RECONFIG_RESP;
  Status status = Status::OK;
  View view;
  void encode(Writer& w) const;
  static ReconfigResp decode(Reader& r);
};

struct NewViewReq {
  static constexpr MsgType kType = MsgType::NEW_VIEW_REQ;
  View view;
  std::vector<NodeAddr> addrs;
  void encode(Writer& w) const;
  static NewViewReq decode(Reader& r);
};
struct NewViewResp {
  static constexpr MsgType kType = MsgType::NEW_VIEW_RESP;
  Status status = Status::OK;
  uint64_t lastApplied = 0;
  void encode(Writer& w) const;
  static NewViewResp decode(Reader& r);
};

struct ClientReq {
  static constexpr MsgType kType = MsgType::CLIENT_REQ;
  Op op;
  void encode(Writer& w) const;
  static ClientReq decode(Reader& r);
};
struct ClientResp {
  static constexpr MsgType kType = MsgType::CLIENT_RESP;
  Reply reply;
  void encode(Writer& w) const;
  static ClientResp decode(Reader& r);
};

struct WaitCommitReq {
  static constexpr MsgType kType = MsgType::WAIT_COMMIT_REQ;
  uint64_t clientId = 0;
  uint64_t seq = 0;
  uint32_t waitMs = 0;
  void encode(Writer& w) const;
  static WaitCommitReq decode(Reader& r);
};
struct WaitCommitResp {
  static constexpr MsgType kType = MsgType::WAIT_COMMIT_RESP;
  Reply reply;
  void encode(Writer& w) const;
  static WaitCommitResp decode(Reader& r);
};

struct ForwardReq {
  static constexpr MsgType kType = MsgType::FORWARD_REQ;
  uint64_t viewNum = 0;
  Op op;
  void encode(Writer& w) const;
  static ForwardReq decode(Reader& r);
};
struct ForwardResp {
  static constexpr MsgType kType = MsgType::FORWARD_RESP;
  Status status = Status::OK;
  void encode(Writer& w) const;
  static ForwardResp decode(Reader& r);
};

struct AckReq {
  static constexpr MsgType kType = MsgType::ACK_REQ;
  uint64_t viewNum = 0;
  uint64_t opIndex = 0;
  void encode(Writer& w) const;
  static AckReq decode(Reader& r);
};
struct AckResp {
  static constexpr MsgType kType = MsgType::ACK_RESP;
  Status status = Status::OK;
  void encode(Writer& w) const;
  static AckResp decode(Reader& r);
};

struct TransferReq {
  static constexpr MsgType kType = MsgType::TRANSFER_REQ;
  uint64_t viewNum = 0;
  uint64_t lastApplied = 0;
  std::string kvBlob;
  std::string dedupBlob;
  uint64_t logHash = 0;
  void encode(Writer& w) const;
  static TransferReq decode(Reader& r);
};
struct TransferResp {
  static constexpr MsgType kType = MsgType::TRANSFER_RESP;
  Status status = Status::OK;
  void encode(Writer& w) const;
  static TransferResp decode(Reader& r);
};

enum class ControlAction : uint8_t { DROP = 1, DELAY = 2, CLEAR = 3 };
struct ControlReq {
  static constexpr MsgType kType = MsgType::CONTROL_REQ;
  ControlAction action = ControlAction::CLEAR;
  int32_t peerId = -1;
  uint32_t value = 0;
  void encode(Writer& w) const;
  static ControlReq decode(Reader& r);
};
struct ControlResp {
  static constexpr MsgType kType = MsgType::CONTROL_RESP;
  Status status = Status::OK;
  void encode(Writer& w) const;
  static ControlResp decode(Reader& r);
};

struct DumpReq {
  static constexpr MsgType kType = MsgType::DUMP_REQ;
  void encode(Writer&) const {}
  static DumpReq decode(Reader&) { return {}; }
};
struct DumpResp {
  static constexpr MsgType kType = MsgType::DUMP_RESP;
  int32_t nodeId = -1;
  uint64_t viewNum = 0;
  uint64_t lastApplied = 0;
  uint64_t stateHash = 0;
  uint64_t numKeys = 0;
  uint64_t logHash = 0;
  uint64_t pendingCount = 0;
  void encode(Writer& w) const;
  static DumpResp decode(Reader& r);
};

template <class M>
std::string pack(const M& m, uint64_t reqId) {
  Writer w;
  m.encode(w);
  return w.finish(M::kType, reqId);
}

template <class M>
M unpack(const Frame& f) {
  if (f.type != M::kType)
    throw CodecError(std::string("expected ") + msgTypeName(M::kType) + ", got " +
                     msgTypeName(f.type));
  Reader r(f.payload);
  M m = M::decode(r);
  if (!r.done()) throw CodecError(std::string("trailing bytes in ") + msgTypeName(M::kType));
  return m;
}

}