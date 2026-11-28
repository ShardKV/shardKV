#include <algorithm>
#include <iostream>
#include <thread>
#include <vector>

#include "common/args.h"
#include "common/config.h"
#include "common/log.h"
#include "common/messages.h"
#include "transport/rpc_client.h"

using namespace shardkv;

static bool echoOnce(RpcClient& rpc, const NodeAddr& a, int timeoutMs, std::string& err) {
  EchoReq req;
  req.text = "hello from echo_client";
  EchoResp resp;
  if (!rpc.call(a, req, resp, timeoutMs)) { err = "no reply"; return false; }
  if (resp.text != req.text || resp.nodeId != a.id) { err = "wrong reply"; return false; }
  return true;
}

int main(int argc, char** argv) {
  try {
    Args args(argc, argv);
    Config cfg = Config::fromFile(args.required("config"));
    int timeoutMs = cfg.rpcTimeoutMs();
    RpcClient rpc;

    if (!args.has("to")) {
      std::vector<NodeAddr> all{cfg.coordinator()};
      for (const auto& kv : cfg.nodes())
        if (!kv.second.spare || args.has("with-spares")) all.push_back(kv.second.addr);
      int bad = 0;
      for (const auto& a : all) {
        std::string err;
        bool ok = echoOnce(rpc, a, timeoutMs, err);
        std::cout << (ok ? "  OK    " : "  FAIL  ") << "node " << a.id << " " << a.host << ":" << a.port
                  << (ok ? "" : "  (" + err + ")") << "\n";
        if (!ok) bad++;
      }
      std::cout << (bad == 0 ? "ALL NODES REACHABLE\n" : std::to_string(bad) + " NODE(S) UNREACHABLE\n");
      return bad == 0 ? 0 : 1;
    }

    int to = std::stoi(args.str("to"));
    NodeAddr target = (to == cfg.coordinator().id) ? cfg.coordinator() : cfg.node(to).addr;
    int count = args.num("count", 1000);
    int threads = args.num("threads", 1);
    std::vector<std::vector<double>> lat(threads);
    std::vector<int> fails(threads, 0);
    std::vector<std::thread> ts;
    uint64_t start = nowMs();
    for (int t = 0; t < threads; t++) {
      ts.emplace_back([&, t] {
        RpcClient myRpc;
        for (int i = 0; i < count; i++) {
          auto t0 = std::chrono::steady_clock::now();
          std::string err;
          if (!echoOnce(myRpc, target, timeoutMs, err)) { fails[t]++; continue; }
          auto t1 = std::chrono::steady_clock::now();
          lat[t].push_back(std::chrono::duration<double, std::micro>(t1 - t0).count());
        }
      });
    }
    for (auto& th : ts) th.join();
    double secs = (nowMs() - start) / 1000.0;
    std::vector<double> all;
    int totalFails = 0;
    for (int t = 0; t < threads; t++) { all.insert(all.end(), lat[t].begin(), lat[t].end()); totalFails += fails[t]; }
    std::sort(all.begin(), all.end());
    if (all.empty()) { std::cout << "all calls failed\n"; return 1; }
    auto pct = [&](double p) { return all[std::min(all.size() - 1, (size_t)(p * all.size()))]; };
    std::cout << "calls=" << all.size() << " failures=" << totalFails << " throughput=" << (int)(all.size() / secs)
              << " req/s  p50=" << pct(0.50) << " us  p99=" << pct(0.99) << " us\n";
    return totalFails == 0 ? 0 : 1;
  } catch (const std::exception& e) {
    std::cerr << "echo_client: " << e.what() << "\n";
    return 1;
  }
}
