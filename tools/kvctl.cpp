#include <cstdio>
#include <iostream>
#include <map>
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

int main(int argc, char** argv) {
  try {
    Args args(argc, argv);
    Config cfg = Config::fromFile(args.required("config"));
    bool check = args.has("check");
    if (!check && !args.has("dump")) {
      std::cerr << "usage: kvctl --config FILE (--dump | --check)\n";
      return 2;
    }

    RpcClient rpc;
    bool allConsistent = true;
    for (int s = 0; s < cfg.numShards(); s++) {
      std::vector<NodeState> nodes;
      for (int id : cfg.initialChain(s)) {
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
      std::printf("shard %d: %s\n", s, consistent ? "CONSISTENT" : "INCONSISTENT");
      if (!consistent) allConsistent = false;
    }
    return (check && !allConsistent) ? 1 : 0;
  } catch (const std::exception& e) {
    std::cerr << "kvctl: " << e.what() << "\n";
    return 1;
  }
}
