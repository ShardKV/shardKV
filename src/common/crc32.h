#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
#include <string>

namespace shardkv {

inline const uint32_t* crcTable() {
  static const std::array<uint32_t, 256> table = [] {
    std::array<uint32_t, 256> t{};
    for (uint32_t i = 0; i < 256; i++) {
      uint32_t c = i;
      for (int k = 0; k < 8; k++) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
      t[i] = c;
    }
    return t;
  }();
  return table.data();
}

inline uint32_t crc32(const std::string& s) {
  const uint32_t* t = crcTable();
  uint32_t c = 0xFFFFFFFFu;
  for (unsigned char b : s) c = t[(c ^ b) & 0xFF] ^ (c >> 8);
  return c ^ 0xFFFFFFFFu;
}

}
