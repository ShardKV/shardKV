#include <cstdio>
#include <iostream>
#include <string>
#include <vector>

#include "common/args.h"
#include "common/config.h"
#include "common/messages.h"
#include "transport/rpc_client.h"

using namespace shardkv;

struct NodeState {
  int id;
  bool ok;
  DumpResp d;
};

static std::string joinIds(const std::vector<int>& ids) {
  std::string s;
  for (int id : ids) s += std::to_string(id) + " ";
  return s;
}

static void printNode(const NodeState& n, int shard) {
  if (!n.ok) {
    std::printf("  node %d shard %d  UNREACHABLE\n", n.id, shard);
    return;
  }
  std::printf("  node %d shard %d  view=%llu lastApplied=%llu state=%016llx log=%016llx keys=%llu pending=%llu\n",
              n.id, shard, (unsigned long long)n.d.viewNum, (unsigned long long)n.d.lastApplied,
              (unsigned long long)n.d.stateHash, (unsigned long long)n.d.logHash,
              (unsigned long long)n.d.numKeys, (unsigned long long)n.d.pendingCount);
}

static int failNode(const Config& cfg, RpcClient& rpc, int id) {
  ReconfigReq req;
  req.shard = cfg.node(id).shard;
  req.kind = ReconfigKind::FAIL;
  req.nodeId = id;
  ReconfigResp resp;
  if (!rpc.call(cfg.coordinator(), req, resp, cfg.rpcTimeoutMs())) {
    std::printf("fail %d: coordinator unreachable\n", id);
    return 1;
  }
  std::printf("fail %d: %s, shard %d view %llu chain (head..tail): %s\n", id, statusName(resp.status), req.shard,
              (unsigned long long)resp.view.num, joinIds(resp.view.chain).c_str());
  return resp.status == Status::OK ? 0 : 1;
}

int main(int argc, char** argv) {
  try {
    Args args(argc, argv);
    Config cfg = Config::fromFile(args.required("config"));
    RpcClient rpc;

    if (args.has("fail")) return failNode(cfg, rpc, std::stoi(args.str("fail")));

    bool check = args.has("check");
    if (!check && !args.has("dump")) {
      std::cerr << "usage: kvctl --config FILE (--dump | --check | --fail ID)\n";
      return 2;
    }

    bool allConsistent = true;
    for (int s = 0; s < cfg.numShards(); s++) {
      QueryReq q;
      q.shard = s;
      QueryResp view;
      if (!rpc.call(cfg.coordinator(), q, view, cfg.rpcTimeoutMs()) || view.view.chain.empty()) {
        std::printf("shard %d: coordinator unreachable or no chain\n", s);
        allConsistent = false;
        continue;
      }

      std::vector<NodeState> nodes;
      for (int id : view.view.chain) {
        NodeState n{id, false, DumpResp{}};
        n.ok = rpc.call(cfg.node(id).addr, DumpReq{}, n.d, cfg.rpcTimeoutMs());
        nodes.push_back(n);
        printNode(n, s);
      }
      if (!check) continue;

      bool consistent = true;
      const NodeState& first = nodes.front();
      for (const auto& n : nodes) {
        if (!n.ok) {
          consistent = false;
          std::printf("  shard %d: node %d unreachable\n", s, n.id);
          continue;
        }
        if (n.d.pendingCount != 0) {
          consistent = false;
          std::printf("  shard %d: node %d has %llu pending\n", s, n.id, (unsigned long long)n.d.pendingCount);
        }
        if (first.ok && (n.d.lastApplied != first.d.lastApplied || n.d.stateHash != first.d.stateHash ||
                         n.d.logHash != first.d.logHash)) {
          consistent = false;
          std::printf("  shard %d: node %d differs from node %d\n", s, n.id, first.id);
        }
      }
      std::printf("shard %d: %s (view %llu, chain %s)\n", s, consistent ? "CONSISTENT" : "INCONSISTENT",
                  (unsigned long long)view.view.num, joinIds(view.view.chain).c_str());
      if (!consistent) allConsistent = false;
    }
    return (check && !allConsistent) ? 1 : 0;
  } catch (const std::exception& e) {
    std::cerr << "kvctl: " << e.what() << "\n";
    return 1;
  }
}
