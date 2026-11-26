#include "common/codec.h"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <sys/socket.h>
#include <unistd.h>

namespace shardkv {

const char* msgTypeName(MsgType t) {
  switch (t) {
    case MsgType::ECHO_REQ: return "ECHO_REQ";
    case MsgType::ECHO_RESP: return "ECHO_RESP";
    case MsgType::PING_REQ: return "PING_REQ";
    case MsgType::PING_RESP: return "PING_RESP";
    case MsgType::QUERY_REQ: return "QUERY_REQ";
    case MsgType::QUERY_RESP: return "QUERY_RESP";
    case MsgType::RECONFIG_REQ: return "RECONFIG_REQ";
    case MsgType::RECONFIG_RESP: return "RECONFIG_RESP";
    case MsgType::NEW_VIEW_REQ: return "NEW_VIEW_REQ";
    case MsgType::NEW_VIEW_RESP: return "NEW_VIEW_RESP";
    case MsgType::CLIENT_REQ: return "CLIENT_REQ";
    case MsgType::CLIENT_RESP: return "CLIENT_RESP";
    case MsgType::WAIT_COMMIT_REQ: return "WAIT_COMMIT_REQ";
    case MsgType::WAIT_COMMIT_RESP: return "WAIT_COMMIT_RESP";
    case MsgType::FORWARD_REQ: return "FORWARD_REQ";
    case MsgType::FORWARD_RESP: return "FORWARD_RESP";
    case MsgType::ACK_REQ: return "ACK_REQ";
    case MsgType::ACK_RESP: return "ACK_RESP";
    case MsgType::TRANSFER_REQ: return "TRANSFER_REQ";
    case MsgType::TRANSFER_RESP: return "TRANSFER_RESP";
    case MsgType::CONTROL_REQ: return "CONTROL_REQ";
    case MsgType::CONTROL_RESP: return "CONTROL_RESP";
    case MsgType::DUMP_REQ: return "DUMP_REQ";
    case MsgType::DUMP_RESP: return "DUMP_RESP";
  }
  return "UNKNOWN";
}

void Writer::u8(uint8_t v) { buf_.push_back(static_cast<char>(v)); }

void Writer::u16(uint16_t v) {
  uint16_t n = htons(v);
  buf_.append(reinterpret_cast<const char*>(&n), 2);
}

void Writer::u32(uint32_t v) {
  uint32_t n = htonl(v);
  buf_.append(reinterpret_cast<const char*>(&n), 4);
}

void Writer::u64(uint64_t v) {
  u32(static_cast<uint32_t>(v >> 32));
  u32(static_cast<uint32_t>(v & 0xffffffffu));
}

void Writer::str(const std::string& s) {
  u32(static_cast<uint32_t>(s.size()));
  buf_.append(s);
}

std::string Writer::finish(MsgType type, uint64_t reqId) const {
  Writer h;
  h.u32(static_cast<uint32_t>(1 + 8 + buf_.size()));
  h.u8(static_cast<uint8_t>(type));
  h.u64(reqId);
  std::string out = h.buf_;
  out.append(buf_);
  return out;
}

void Reader::need(size_t n) const {
  if (pos_ + n > data_.size())
    throw CodecError("truncated message: need " + std::to_string(n) + " bytes at offset " +
                     std::to_string(pos_) + " of " + std::to_string(data_.size()));
}

uint8_t Reader::u8() {
  need(1);
  return static_cast<uint8_t>(data_[pos_++]);
}

uint16_t Reader::u16() {
  need(2);
  uint16_t n;
  std::memcpy(&n, data_.data() + pos_, 2);
  pos_ += 2;
  return ntohs(n);
}

uint32_t Reader::u32() {
  need(4);
  uint32_t n;
  std::memcpy(&n, data_.data() + pos_, 4);
  pos_ += 4;
  return ntohl(n);
}

uint64_t Reader::u64() {
  uint64_t hi = u32();
  uint64_t lo = u32();
  return (hi << 32) | lo;
}

std::string Reader::str() {
  uint32_t n = u32();
  need(n);
  std::string s = data_.substr(pos_, n);
  pos_ += n;
  return s;
}

static bool readExact(int fd, char* buf, size_t n) {
  size_t got = 0;
  while (got < n) {
    ssize_t r = ::recv(fd, buf + got, n - got, 0);
    if (r == 0) return false;
    if (r < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    got += static_cast<size_t>(r);
  }
  return true;
}

bool writeAll(int fd, const std::string& bytes) {
  size_t sent = 0;
  while (sent < bytes.size()) {
    ssize_t r = ::send(fd, bytes.data() + sent, bytes.size() - sent, MSG_NOSIGNAL);
    if (r < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    sent += static_cast<size_t>(r);
  }
  return true;
}

bool readFrame(int fd, Frame& out) {
  uint32_t lenNet;
  if (!readExact(fd, reinterpret_cast<char*>(&lenNet), 4)) return false;
  uint32_t len = ntohl(lenNet);
  if (len < 9 || len > kMaxFrameBytes) return false;
  std::string body(len, '\0');
  if (!readExact(fd, &body[0], len)) return false;
  Reader r(body);
  out.type = static_cast<MsgType>(r.u8());
  out.reqId = r.u64();
  out.payload = body.substr(9);
  return true;
}

bool parseFrame(const std::string& bytes, Frame& out) {
  try {
    Reader r(bytes);
    uint32_t len = r.u32();
    if (len < 9 || len + 4 != bytes.size()) return false;
    out.type = static_cast<MsgType>(r.u8());
    out.reqId = r.u64();
    out.payload = bytes.substr(13);
    return true;
  } catch (const CodecError&) {
    return false;
  }
}

}