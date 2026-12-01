#include <chrono>
#include <cstdio>
#include <iostream>
#include <string>
#include <thread>

#include "client/kvclient.h"
#include "common/args.h"
#include "common/config.h"
#include "common/messages.h"
#include "transport/rpc_client.h"

using namespace shardkv;

static void pause100() { std::this_thread::sleep_for(std::chrono::milliseconds(100)); }

static const NodeAddr* addrOf(const QueryResp& v, int id) {
  for (const auto& a : v.addrs)
    if (a.id == id) return &a;
  return nullptr;
}

static bool lastAppliedOf(RpcClient& rpc, const NodeAddr& node, int timeout, uint64_t& out) {
  for (int i = 0; i < 50; i++) {
    DumpResp d;
    if (rpc.call(node, DumpReq{}, d, timeout)) {
      out = d.lastApplied;
      return true;
    }
    pause100();
  }
  return false;
}

static bool sendWrite(RpcClient& rpc, const NodeAddr& head, const NodeAddr& tail, int timeout, uint64_t clientId,
                      uint64_t seq, const std::string& key, const std::string& value, Status& headStatus,
                      Reply& final) {
  for (int i = 0; i < 50; i++) {
    ClientReq req;
    req.op.clientId = clientId;
    req.op.seq = seq;
    req.op.type = OpType::PUT;
    req.op.key = key;
    req.op.value = value;
    ClientResp resp;
    if (!rpc.call(head, req, resp, timeout)) {
      pause100();
      continue;
    }
    headStatus = resp.reply.status;
    if (headStatus != Status::ACCEPTED) return false;
    WaitCommitReq w;
    w.clientId = clientId;
    w.seq = seq;
    w.waitMs = static_cast<uint32_t>(timeout - 100);
    WaitCommitResp wr;
    if (rpc.call(tail, w, wr, timeout)) {
      final = wr.reply;
      return true;
    }
    pause100();
  }
  return false;
}

int main(int argc, char** argv) {
  try {
    Args args(argc, argv);
    Config cfg = Config::fromFile(args.required("config"));
    int phase = args.num("phase", 1);
    const uint64_t clientId = 424242;
    const std::string key = "t6key";
    int timeout = cfg.rpcTimeoutMs();
    RpcClient rpc;

    QueryReq q;
    q.shard = shardOf(key, cfg.numShards());
    QueryResp view;
    bool haveView = false;
    for (int i = 0; i < 50 && !haveView; i++) {
      haveView = rpc.call(cfg.coordinator(), q, view, timeout) && !view.view.chain.empty();
      if (!haveView) pause100();
    }
    if (!haveView) {
      std::printf("T6 FAIL: no view from coordinator\n");
      return 1;
    }
    const NodeAddr* head = addrOf(view, view.view.head());
    const NodeAddr* tail = addrOf(view, view.view.tail());
    if (!head || !tail) {
      std::printf("T6 FAIL: view has no head or tail address\n");
      return 1;
    }

    bool ok = true;
    auto check = [&](bool cond, const std::string& what) {
      if (!cond) {
        ok = false;
        std::printf("  FAIL: %s\n", what.c_str());
      }
    };
    auto write = [&](uint64_t seq, const std::string& value, const std::string& label) {
      Status hs = Status::ERR_RETRY;
      Reply fin;
      bool sent = sendWrite(rpc, *head, *tail, timeout, clientId, seq, key, value, hs, fin);
      std::printf("  %s: head=%s commit=%s\n", label.c_str(), statusName(hs), sent ? statusName(fin.status) : "none");
      check(sent && hs == Status::ACCEPTED && fin.status == Status::OK, label + " not accepted and committed");
    };

    uint64_t before = 0, after = 0;
    check(lastAppliedOf(rpc, *head, timeout, before), "head unreachable before writes");

    uint64_t expectDelta;
    if (phase == 1) {
      write(1, "v1", "PUT v1 seq 1");
      write(2, "v2", "PUT v2 seq 2");
      write(1, "v1", "resend seq 1");
      expectDelta = 2;
    } else {
      write(1, "v1", "resend seq 1");
      write(2, "v2", "resend seq 2");
      expectDelta = 0;
    }

    KVClient kv(cfg);
    Reply g = kv.get(key);
    check(g.status == Status::OK && g.value == "v2", "value is not v2 (got " + std::string(statusName(g.status)) +
                                                         " " + g.value + ")");
    check(lastAppliedOf(rpc, *head, timeout, after), "head unreachable after writes");
    check(after - before == expectDelta, "head applied " + std::to_string(after - before) + " ops, expected " +
                                             std::to_string(expectDelta));

    std::printf("T6 phase %d %s: value=%s head lastApplied %llu -> %llu\n", phase, ok ? "PASS" : "FAIL",
                g.value.c_str(), (unsigned long long)before, (unsigned long long)after);
    return ok ? 0 : 1;
  } catch (const std::exception& e) {
    std::cerr << "t6_check: " << e.what() << "\n";
    return 1;
  }
}
