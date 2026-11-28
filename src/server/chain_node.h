#pragma once
#include <cstdint>
#include <map>
#include <memory>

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
  void run();
  void stop();

 private:
  ClientResp onClient(const ClientReq& req);
  WaitCommitResp onWaitCommit(const WaitCommitReq& req);
  ForwardResp onForward(const ForwardReq& req);
  AckResp onAck(const AckReq& req);
  NewViewResp onNewView(const NewViewReq& req);
  TransferResp onTransfer(const TransferReq& req);  
  DumpResp onDump(const DumpReq& req);

  int id_;
  const Config& cfg_;
  Storage& storage_;
  KVStore kv_;
  Dedup dedup_;
  CommitWaiters waiters_;
  View view_;
  uint64_t lastApplied_ = 0;
  std::map<uint64_t, Op> pending_;
};

}
