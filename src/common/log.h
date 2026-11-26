#pragma once
#include <cstdint>
#include <string>

namespace shardkv {

void logInit(int nodeId, const std::string& role, const std::string& filePath = "");
void logSetRole(const std::string& role);
void logPrintf(const char* fmt, ...) __attribute__((format(printf, 1, 2)));
uint64_t nowMs();

}

#define LOG(...) ::shardkv::logPrintf(__VA_ARGS__)
