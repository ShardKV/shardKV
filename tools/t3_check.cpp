#include <algorithm>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <limits>
#include <map>
#include <sstream>
#include <string>
#include <vector>

#include "client/kvclient.h"
#include "common/args.h"
#include "common/config.h"

using namespace shardkv;

struct Put {
  uint64_t start;
  uint64_t end;
  bool acked;
  std::string tag;
};

static std::string tagOf(const std::string& v) {
  size_t p = v.find('x');
  return p == std::string::npos ? v : v.substr(0, p);
}

int main(int argc, char** argv) {
  try {
    Args args(argc, argv);
    Config cfg = Config::fromFile(args.required("config"));
    std::string csv = args.required("csv");
    uint64_t killUs = std::stoull(args.required("kill-us"));
    const uint64_t INF = std::numeric_limits<uint64_t>::max();
    const uint64_t WINDOW_US = 5000000;

    std::ifstream in(csv);
    if (!in) throw std::runtime_error("cannot open " + csv);
    std::string line;
    std::getline(in, line);

    std::map<int, std::vector<Put>> puts;
    std::map<std::string, std::vector<uint64_t>> okEnds;
    size_t rows = 0;

    while (std::getline(in, line)) {
      std::vector<std::string> f;
      std::stringstream ss(line);
      for (std::string c; std::getline(ss, c, ',');) f.push_back(c);
      if (f.size() < 7) continue;
      while (f.size() < 8) f.push_back("");
      rows++;
      char op = f[2].empty() ? '?' : f[2][0];
      int key = std::stoi(f[3]);
      uint64_t start = std::stoull(f[4]);
      uint64_t end = std::stoull(f[5]);
      if (f[6] == "OK" || f[6] == "ERR_NO_KEY") okEnds[f[0]].push_back(end);
      if (op == 'P') puts[key].push_back(Put{start, f[6] == "OK" ? end : INF, f[6] == "OK", f[7]});
    }

    double gapSum = 0, gapMax = 0;
    int gapN = 0;
    for (auto& c : okEnds) {
      std::vector<uint64_t>& e = c.second;
      std::sort(e.begin(), e.end());
      uint64_t best = 0;
      for (size_t i = 1; i < e.size(); i++) {
        if (e[i] < killUs || e[i - 1] > killUs + WINDOW_US) continue;
        best = std::max(best, e[i] - e[i - 1]);
      }
      if (best == 0) continue;
      double g = best / 1000.0;
      gapSum += g;
      gapMax = std::max(gapMax, g);
      gapN++;
    }

    KVClient kv(cfg);
    int violations = 0;
    size_t acked = 0;
    auto report = [&](const std::string& msg) {
      violations++;
      if (violations <= 10) std::cout << "  violation: " << msg << "\n";
    };

    for (const auto& kp : puts) {
      const std::string key = "key" + std::to_string(kp.first);
      const std::vector<Put>& ps = kp.second;
      const Put* w = nullptr;
      for (const auto& p : ps) {
        if (!p.acked) continue;
        acked++;
        if (!w || p.end > w->end) w = &p;
      }

      Reply r = kv.get(key);
      if (r.status == Status::ERR_NO_KEY) {
        if (w) report(key + ": missing, but acknowledged write " + w->tag + " exists");
        continue;
      }
      if (r.status != Status::OK) {
        report(key + ": final read failed with " + statusName(r.status));
        continue;
      }
      std::string fin = tagOf(r.value);
      const Put* src = nullptr;
      for (const auto& p : ps)
        if (p.tag == fin) src = &p;
      if (!src) {
        report(key + ": final value " + fin + " matches no write in the CSV");
        continue;
      }
      if (w && src != w && src->end <= w->start)
        report(key + ": final value " + fin + " is older than acknowledged write " + w->tag);
    }

    std::printf("rows=%zu keys=%zu acked_writes=%zu clients=%d client_gap_ms_mean=%.1f client_gap_ms_max=%.1f\n",
                rows, puts.size(), acked, gapN, gapN ? gapSum / gapN : 0.0, gapMax);
    if (violations == 0) {
      std::printf("T3 PASS\n");
      return 0;
    }
    std::printf("T3 FAIL %d violations\n", violations);
    return 1;
  } catch (const std::exception& e) {
    std::cerr << "t3_check: " << e.what() << "\n";
    return 1;
  }
}
