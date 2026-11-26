#pragma once
#include <cstdint>
#include <stdexcept>
#include <string>

namespace shardkv {

enum class MsgType : uint8_t {
  ECHO_REQ = 1,         ECHO_RESP = 2,
  PING_REQ = 10,        PING_RESP = 11,
  QUERY_REQ = 12,       QUERY_RESP = 13,
  RECONFIG_REQ = 14,    RECONFIG_RESP = 15,
  NEW_VIEW_REQ = 16,    NEW_VIEW_RESP = 17,
  CLIENT_REQ = 20,      CLIENT_RESP = 21,
  WAIT_COMMIT_REQ = 22, WAIT_COMMIT_RESP = 23,
  FORWARD_REQ = 30,     FORWARD_RESP = 31,
  ACK_REQ = 32,         ACK_RESP = 33,
  TRANSFER_REQ = 34,    TRANSFER_RESP = 35,
  CONTROL_REQ = 40,     CONTROL_RESP = 41,
  DUMP_REQ = 42,        DUMP_RESP = 43
};

const char* msgTypeName(MsgType t);

struct CodecError : std::runtime_error {
  explicit CodecError(const std::string& m) : std::runtime_error(m) {}
};

struct Frame {
  MsgType type = MsgType::ECHO_REQ;
  uint64_t reqId = 0;
  std::string payload;
};

constexpr uint32_t kMaxFrameBytes = 64u * 1024 * 1024;

class Writer {
 public:
  void u8(uint8_t v);
  void u16(uint16_t v);
  void u32(uint32_t v);
  void u64(uint64_t v);
  void i32(int32_t v) { u32(static_cast<uint32_t>(v)); }
  void str(const std::string& s);
  const std::string& payload() const { return buf_; }
  std::string finish(MsgType type, uint64_t reqId) const;

 private:
  std::string buf_;
};

class Reader {
 public:
  explicit Reader(const std::string& data) : data_(data) {}
  uint8_t u8();
  uint16_t u16();
  uint32_t u32();
  uint64_t u64();
  int32_t i32() { return static_cast<int32_t>(u32()); }
  std::string str();
  bool done() const { return pos_ == data_.size(); }

 private:
  void need(size_t n) const;
  const std::string& data_;
  size_t pos_ = 0;
};

bool readFrame(int fd, Frame& out);
bool writeAll(int fd, const std::string& bytes);
bool parseFrame(const std::string& bytes, Frame& out);

} 