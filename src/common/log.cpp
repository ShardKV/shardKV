#include "common/log.h"

#include <chrono>
#include <cstdarg>
#include <cstdio>
#include <mutex>

namespace shardkv {

namespace {
std::mutex g_mu;
int g_node = -1;
std::string g_role = "INIT";
FILE* g_out = stderr;
}

uint64_t nowMs() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

void logInit(int nodeId, const std::string& role, const std::string& filePath) {
  std::lock_guard<std::mutex> g(g_mu);
  g_node = nodeId;
  g_role = role;
  if (!filePath.empty()) {
    FILE* f = std::fopen(filePath.c_str(), "a");
    if (f) g_out = f;
    else std::fprintf(stderr, "log: cannot open %s, using stderr\n", filePath.c_str());
  }
}

void logSetRole(const std::string& role) {
  std::lock_guard<std::mutex> g(g_mu);
  g_role = role;
}

void logPrintf(const char* fmt, ...) {
  char msg[2048];
  va_list ap;
  va_start(ap, fmt);
  std::vsnprintf(msg, sizeof(msg), fmt, ap);
  va_end(ap);
  std::lock_guard<std::mutex> g(g_mu);
  std::fprintf(g_out, "[%llu][node %d][%s] %s\n", (unsigned long long)nowMs(), g_node,
               g_role.c_str(), msg);
  std::fflush(g_out);
}

}
