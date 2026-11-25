#include "common/codec.h"
#include "test_framework.h"

using namespace shardkv;

TEST(codec_primitives_roundtrip) {
  Writer w;
  w.u8(0xAB); w.u16(0xBEEF); w.u32(0xDEADBEEF); w.u64(0x0123456789ABCDEFULL);
  w.i32(-42); w.str(""); w.str(std::string("bin\0ary", 7));
  Reader r(w.payload());
  CHECK_EQ(r.u8(), 0xAB);
  CHECK_EQ(r.u16(), 0xBEEF);
  CHECK_EQ(r.u32(), 0xDEADBEEFu);
  CHECK_EQ(r.u64(), 0x0123456789ABCDEFULL);
  CHECK_EQ(r.i32(), -42);
  CHECK_EQ(r.str(), "");
  CHECK_EQ(r.str(), std::string("bin\0ary", 7));
  CHECK(r.done());
}

TEST(codec_big_endian_on_wire) {
  Writer w;
  w.u32(0x0A0B0C0D);
  const std::string& b = w.payload();
  CHECK_EQ((unsigned char)b[0], 0x0A);
  CHECK_EQ((unsigned char)b[3], 0x0D);
}

TEST(codec_truncated_input_throws) {
  Writer w;
  w.u32(7);
  Reader r(w.payload());
  CHECK_THROWS(r.u64());
  Writer w2;
  w2.u32(100);
  Reader r2(w2.payload());
  CHECK_THROWS(r2.str());
}

TEST(codec_frame_roundtrip) {
  Writer w;
  w.str("payload");
  std::string bytes = w.finish(MsgType::FORWARD_REQ, 77);
  CHECK_EQ(bytes.size(), 4u + 1 + 8 + 4 + 7);
  Frame f;
  CHECK(parseFrame(bytes, f));
  CHECK(f.type == MsgType::FORWARD_REQ);
  CHECK_EQ(f.reqId, 77u);
  Reader r(f.payload);
  CHECK_EQ(r.str(), "payload");
}

TEST(codec_frame_rejects_bad_length) {
  Writer w;
  w.str("x");
  std::string bytes = w.finish(MsgType::ECHO_REQ, 1);
  Frame f;
  CHECK(!parseFrame(bytes.substr(0, bytes.size() - 1), f));
}