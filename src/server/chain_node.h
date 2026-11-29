#pragma once
#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>

#include "common/config.h"
#include "kv/dedup.h"
#include "kv/kvstore.h"
#include "server/commit_waiters.h"
#include "storage/storage.h"
#include "transport/rpc_client.h"
#include "transport/rpc_server.h"

namespace shardkv {

class ChainNode {
 public:
  ChainNode(int id, const Config& cfg, Storage& storage);
  void run(const std::atomic<bool>& stop);

 private:
  ClientResp onClient(const ClientReq& req);
  WaitCommitResp onWaitCommit(const WaitCommitReq& req);
  DumpResp onDump(const DumpReq& req);

  void recover();
  void pingLoop(const std::atomic<bool>& stop);
  void installView(const View& v);  // caller holds mu_
  bool isHead() const { return view_.head() == id_; }
  bool isTail() const { return view_.tail() == id_; }

  int id_;
  int shard_;
  const Config& cfg_;
  Storage& storage_;
  std::mutex mu_;
  KVStore kv_;
  Dedup dedup_;
  CommitWaiters waiters_;
  View view_;
  uint64_t lastApplied_ = 0;
  std::map<uint64_t, Op> pending_;
  RpcClient rpc_;
  std::unique_ptr<RpcServer> srv_;
};

}
