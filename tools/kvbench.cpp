#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "client/kvclient.h"
#include "common/args.h"
#include "common/config.h"

using namespace shardkv;

struct Rec {
  uint64_t clientId;
  uint64_t seq;
  char op;
  int key;
  uint64_t startUs;
  uint64_t endUs;
  Status status;
  std::string val;
};

static uint64_t nowUs() {
  using namespace std::chrono;
  return duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
}

static std::string tagOf(const std::string& v) {
  size_t p = v.find('x');
  return p == std::string::npos ? v : v.substr(0, p);
}

static bool fileEmpty(const std::string& path) {
  std::ifstream f(path);
  return !f.good() || f.peek() == std::ifstream::traits_type::eof();
}

int main(int argc, char** argv) {
  try {
    Args args(argc, argv);
    Config cfg = Config::fromFile(args.required("config"));
    int nthreads = args.num("threads", 8);
    int duration = args.num("duration", 10);
    int warmup = args.num("warmup", 0);
    int mix = args.num("mix", 50);
    std::string dist = args.str("dist", "uniform");
    int nkeys = args.num("keys", 10000);
    int vsize = args.num("value-size", 100);
    std::string out = args.str("out", "");
    std::string summary = args.str("summary", "");
    std::string label = args.str("label", "");
    if (dist != "uniform" && dist != "zipf") throw std::runtime_error("--dist must be uniform or zipf");
    if (warmup >= duration) throw std::runtime_error("--warmup must be shorter than --duration");

    std::vector<double> cdf;
    if (dist == "zipf") {
      cdf.resize(nkeys);
      double sum = 0;
      for (int i = 0; i < nkeys; i++) {
        sum += 1.0 / std::pow(i + 1, 0.99);
        cdf[i] = sum;
      }
      for (double& c : cdf) c /= sum;
    }

    std::vector<std::vector<Rec>> recs(nthreads);
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(duration);
    uint64_t t0 = nowUs();
    uint64_t measureFrom = t0 + static_cast<uint64_t>(warmup) * 1000000;
    std::vector<std::thread> ts;

    for (int t = 0; t < nthreads; t++) {
      ts.emplace_back([&, t] {
        KVClient kv(cfg);
        std::mt19937_64 rng(nowUs() + t * 7919);
        std::uniform_real_distribution<double> unit(0.0, 1.0);
        std::uniform_int_distribution<int> pct(0, 99);
        std::uniform_int_distribution<int> ukey(0, nkeys - 1);

        while (std::chrono::steady_clock::now() < deadline) {
          int k = dist == "zipf"
                      ? (int)(std::lower_bound(cdf.begin(), cdf.end(), unit(rng)) - cdf.begin())
                      : ukey(rng);
          if (k >= nkeys) k = nkeys - 1;
          std::string key = "key" + std::to_string(k);

          Rec r;
          r.clientId = kv.clientId();
          r.seq = kv.lastSeq() + 1;
          r.key = k;
          r.op = pct(rng) < mix ? 'P' : 'G';
          r.startUs = nowUs();
          Reply rep;
          if (r.op == 'P') {
            r.val = "c" + std::to_string(r.clientId) + "-" + std::to_string(r.seq);
            std::string v = r.val;
            if ((int)v.size() < vsize) v.append(vsize - v.size(), 'x');
            rep = kv.put(key, v);
          } else {
            rep = kv.get(key);
            r.val = tagOf(rep.value);
          }
          r.endUs = nowUs();
          r.status = rep.status;
          recs[t].push_back(std::move(r));
        }
      });
    }
    for (auto& th : ts) th.join();
    uint64_t tEnd = nowUs();
    double secs = (tEnd - measureFrom) / 1e6;

    std::vector<double> lat;
    size_t errors = 0;
    for (const auto& v : recs)
      for (const auto& r : v) {
        if (r.status != Status::OK && r.status != Status::ERR_NO_KEY) errors++;
        if (r.startUs < measureFrom) continue;
        lat.push_back((double)(r.endUs - r.startUs));
      }
    std::sort(lat.begin(), lat.end());
    auto pct = [&](double p) { return lat.empty() ? 0.0 : lat[std::min(lat.size() - 1, (size_t)(p * lat.size()))]; };
    double tput = lat.size() / secs;
    std::printf("ops=%zu errors=%zu throughput=%.0f ops/s p50=%.0f us p99=%.0f us\n", lat.size(), errors, tput,
                pct(0.50), pct(0.99));

    if (!summary.empty()) {
      bool header = fileEmpty(summary);
      std::ofstream s(summary, std::ios::app);
      if (header) s << "label,threads,mix,dist,keys,duration,warmup,ops,throughput,p50_us,p99_us,errors\n";
      s << label << "," << nthreads << "," << mix << "," << dist << "," << nkeys << "," << duration << ","
        << warmup << "," << lat.size() << "," << (long)tput << "," << (long)pct(0.50) << ","
        << (long)pct(0.99) << "," << errors << "\n";
    }

    if (!out.empty()) {
      std::ofstream f(out);
      f << "clientId,seq,op,key,startUs,endUs,status,value\n";
      for (const auto& v : recs)
        for (const auto& r : v)
          f << r.clientId << "," << r.seq << "," << r.op << "," << r.key << "," << r.startUs << "," << r.endUs
            << "," << statusName(r.status) << "," << r.val << "\n";
    }
    return errors == 0 ? 0 : 1;
  } catch (const std::exception& e) {
    std::cerr << "kvbench: " << e.what() << "\n";
    return 1;
  }
}
