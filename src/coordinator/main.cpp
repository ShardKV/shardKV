#include <atomic>
#include <csignal>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "common/args.h"
#include "common/config.h"
#include "common/log.h"
#include "common/messages.h"
#include "coordinator/coordinator.h"
#include "transport/rpc_client.h"
#include "transport/rpc_server.h"

using namespace shardkv;

static std::atomic<bool> g_stop{false};
static void onSignal(int) { g_stop = true; }

static std::string joinIds(const std::vector<int>& ids) {
  std::string s;
  for (int id : ids) s += std::to_string(id) + " ";
  return s.empty() ? "none" : s;
}

int main(int argc, char** argv) {
  try {
    Args args(argc, argv);
    Config cfg = Config::fromFile(args.required("config"));
    const NodeAddr& me = cfg.coordinator();
    logInit(me.id, "COORD", args.str("log"));

    Coordinator coord(cfg, nowMs());
    RpcServer srv(me.port, cfg.serverThreads());

    srv.handle<EchoReq, EchoResp>([&me](const EchoReq& r) {
      EchoResp out;
      out.nodeId = me.id;
      out.text = r.text;
      return out;
    });
    srv.handle<PingReq, PingResp>([&coord](const PingReq& r) { return coord.onPing(r, nowMs()); });
    srv.handle<QueryReq, QueryResp>([&coord](const QueryReq& r) { return coord.onQuery(r); });
    srv.handle<ReconfigReq, ReconfigResp>([&coord, &cfg](const ReconfigReq& r) {
      ReconfigResp resp = coord.onReconfig(r);
      if (resp.status != Status::OK) {
        LOG("reconfig shard %d node %d refused: %s", r.shard, r.nodeId, statusName(resp.status));
        return resp;
      }
      LOG("reconfig shard %d: %s node %d, view %llu chain (head..tail): %s", r.shard, r.kind == ReconfigKind::JOIN ? "added" : "removed", r.nodeId,
          (unsigned long long)resp.view.num, joinIds(resp.view.chain).c_str());
      NewViewReq nv;
      nv.view = resp.view;
      for (int id : resp.view.chain) nv.addrs.push_back(cfg.node(id).addr);
      RpcClient rpc;
      for (auto it = resp.view.chain.rbegin(); it != resp.view.chain.rend(); ++it) {
        int id = *it;
        NewViewResp nr;
        if (!rpc.call(cfg.node(id).addr, nv, nr, cfg.rpcTimeoutMs()))
          LOG("new view push to node %d failed (it will get the view from its next ping)", id);
      }
      return resp;
    });

    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);
    srv.start();
    LOG("coordinator listening on port %u; %d shard(s)", (unsigned)srv.port(), cfg.numShards());
    for (int s = 0; s < cfg.numShards(); s++) {
      std::string chain;
      for (int n : cfg.initialChain(s)) chain += std::to_string(n) + " ";
      LOG("shard %d initial chain (head..tail): %s", s, chain.c_str());
    }

    std::thread watcher([&coord] {
      std::vector<int> last;
      while (!g_stop) {
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        std::vector<int> now = coord.suspected(nowMs());
        if (now != last) {
          LOG("suspected nodes: %s", joinIds(now).c_str());
          last = now;
        }
      }
    });

    while (!g_stop) std::this_thread::sleep_for(std::chrono::milliseconds(200));
    watcher.join();
    srv.stop();
  } catch (const std::exception& e) {
    std::cerr << "coordinator: " << e.what() << "\n";
    return 1;
  }
  return 0;
}
