#pragma once
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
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
  ForwardResp onForward(const ForwardReq& req);
  AckResp onAck(const AckReq& req);
  NewViewResp onNewView(const NewViewReq& req);
  TransferResp onTransfer(const TransferReq& req);
  DumpResp onDump(const DumpReq& req);

  Reply applyOp(const Op& op);                  
  void mixLog(const Op& op);                    
  void maybeSnapshot();                         
  void passOn(const Op& op, const Reply& rep);  
  void scheduleAck(uint64_t opIndex);           
  void installView(const View& v);              
  void recover();
  void pingLoop(const std::atomic<bool>& stop);
  void forwardLoop(const std::atomic<bool>& stop);
  void ackLoop(const std::atomic<bool>& stop);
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
  bool member_ = false;
  bool synced_ = false;
  bool needTransfer_ = false;
  uint64_t lastApplied_ = 0;
  uint64_t logHash_ = 0;
  uint64_t opsSinceSnapshot_ = 0;
  uint64_t snapshotEvery_ = 20000;
  bool logOps_ = true;
  std::map<uint64_t, Op> pending_;
  std::deque<Op> outQueue_;
  std::condition_variable outCv_;
  uint64_t ackToSend_ = 0;
  uint64_t ackSent_ = 0;
  std::condition_variable ackCv_;
  RpcClient rpc_;
  std::unique_ptr<RpcServer> srv_;
};

}
