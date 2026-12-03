#include "server/chain_node.h"

#include <algorithm>
#include <chrono>
#include <string>
#include <thread>

#include "common/log.h"
#include "transport/fault.h"

namespace shardkv {

static const char* roleOf(const View& v, int id) {
  bool head = v.head() == id;
  bool tail = v.tail() == id;
  if (head && tail) return "HEAD+TAIL";
  if (head) return "HEAD";
  if (tail) return "TAIL";
  if (v.indexOf(id) >= 0) return "MIDDLE";
  return "IDLE";
}

static std::string chainStr(const View& v) {
  std::string s;
  for (int id : v.chain) s += std::to_string(id) + " ";
  return s;
}

ChainNode::ChainNode(int id, const Config& cfg, Storage& storage)
    : id_(id), shard_(cfg.node(id).shard), cfg_(cfg), storage_(storage) {
  view_.shard = shard_;
  snapshotEvery_ = static_cast<uint64_t>(cfg.intOption("snapshot_every", 20000));
  logOps_ = cfg.intOption("log_ops", 1) != 0;
}

Reply ChainNode::applyOp(const Op& op) {
  Reply rep = kv_.apply(op);
  storage_.append(op);
  storage_.sync();
  dedup_.record(op.clientId, op.seq, rep);
  lastApplied_ = op.opIndex;
  mixLog(op);
  maybeSnapshot();
  return rep;
}

void ChainNode::mixLog(const Op& op) {
  std::string entry = std::to_string(logHash_) + "|" + std::to_string(op.opIndex) + "|" +
                      std::to_string(op.clientId) + "|" + std::to_string(op.seq) + "|" + opName(op.type) +
                      "|" + op.key + "|" + op.value;
  logHash_ = fnv1a(entry);
}

void ChainNode::maybeSnapshot() {
  if (snapshotEvery_ == 0 || ++opsSinceSnapshot_ < snapshotEvery_) return;
  storage_.writeSnapshot(kv_.serialize(), dedup_.serialize(), lastApplied_, logHash_);
  opsSinceSnapshot_ = 0;
  LOG("snapshot at index %llu (%zu keys)", (unsigned long long)lastApplied_, kv_.size());
}

void ChainNode::scheduleAck(uint64_t opIndex) {
  if (opIndex > ackToSend_) {
    ackToSend_ = opIndex;
    ackCv_.notify_one();
  }
}

void ChainNode::passOn(const Op& op, const Reply& rep) {
  if (isTail()) {
    waiters_.notify(op.clientId, op.seq, rep);
    scheduleAck(op.opIndex);
  } else {
    pending_[op.opIndex] = op;
    outQueue_.push_back(op);
    outCv_.notify_one();
  }
}

void ChainNode::recover() {
  Recovered r = storage_.recover();
  kv_.load(r.kvBlob);
  dedup_.load(r.dedupBlob);
  lastApplied_ = r.snapshotIndex;
  logHash_ = r.logHash;
  for (const Op& op : r.walOps) {
    Reply rep = kv_.apply(op);
    dedup_.record(op.clientId, op.seq, rep);
    lastApplied_ = op.opIndex;
    mixLog(op);
  }
  LOG("recovered: lastApplied=%llu keys=%zu", (unsigned long long)lastApplied_, kv_.size());
}

void ChainNode::installView(const View& v) {
  int oldSucc = view_.successorOf(id_);
  int oldPred = view_.predecessorOf(id_);
  bool wasHead = member_ && isHead();
  bool wasTail = member_ && isTail();
  bool wasMember = member_;
  std::vector<int> oldChain = view_.chain;

  view_ = v;
  bool isMember = view_.indexOf(id_) >= 0;
  int newSucc = view_.successorOf(id_);
  int newPred = view_.predecessorOf(id_);
  logSetRole(roleOf(view_, id_));
  LOG("installed view %llu chain (head..tail): %s", (unsigned long long)view_.num, chainStr(view_).c_str());
  storage_.writeMeta(view_.num);
  outCv_.notify_all();
  ackCv_.notify_all();

  if (!isMember) {
    if (wasMember) LOG("not in the chain any more");
    member_ = false;
    synced_ = false;
    needTransfer_ = false;
    waiters_.failAll();
    outQueue_.clear();
    pending_.clear();
    return;
  }

  if (!wasMember) {
    member_ = true;
    synced_ = view_.num == 1 && lastApplied_ == 0;
    if (!synced_ && newPred < 0) synced_ = true;
    if (synced_) {
      LOG("serving from local state: lastApplied=%llu", (unsigned long long)lastApplied_);
    } else {
      LOG("joining: waiting for a snapshot from node %d", newPred);
      waiters_.failAll();
      outQueue_.clear();
      pending_.clear();
    }
    return;
  }

  if (wasTail) waiters_.failAll();
  if (!wasHead && isHead()) LOG("became head, next index %llu", (unsigned long long)(lastApplied_ + 1));

  bool succIsNew = newSucc >= 0 && std::find(oldChain.begin(), oldChain.end(), newSucc) == oldChain.end();
  if (!wasTail && isTail()) {
    LOG("became tail: committing %zu pending ops up to index %llu", pending_.size(),
        (unsigned long long)lastApplied_);
    pending_.clear();
    outQueue_.clear();
    scheduleAck(lastApplied_);
  } else if (newSucc != oldSucc && newSucc >= 0) {
    outQueue_.clear();
    if (succIsNew) {
      LOG("node %d joined after me: sending a snapshot before forwarding", newSucc);
      needTransfer_ = true;
    } else {
      LOG("new successor %d: resending %zu pending ops", newSucc, pending_.size());
      for (const auto& p : pending_) outQueue_.push_back(p.second);
    }
    outCv_.notify_one();
  }

  if (!synced_ && newPred < 0) {
    synced_ = true;
    LOG("first in the chain with no one to sync from: serving from local state, lastApplied=%llu", (unsigned long long)lastApplied_);
  }
  if (newPred != oldPred) {
    LOG("new predecessor %d", newPred);
    ackSent_ = 0;
    ackCv_.notify_one();
  }
}

ClientResp ChainNode::onClient(const ClientReq& req) {
  const Op& in = req.op;
  ClientResp resp;
  std::lock_guard<std::mutex> g(mu_);

  if (!synced_) {
    resp.reply.status = Status::ERR_RETRY;
    return resp;
  }
  if (shardOf(in.key, cfg_.numShards()) != shard_) {
    resp.reply.status = Status::ERR_WRONG_SERVER;
    return resp;
  }

  if (in.type == OpType::GET) {
    if (!isTail()) {
      resp.reply.status = Status::ERR_WRONG_SERVER;
      return resp;
    }
    resp.reply = kv_.apply(in);
    return resp;
  }

  if (!isHead()) {
    resp.reply.status = Status::ERR_WRONG_SERVER;
    return resp;
  }
  if (dedup_.lookup(in.clientId, in.seq)) {
    resp.reply.status = Status::ACCEPTED;
    return resp;
  }

  Op op = in;
  op.opIndex = lastApplied_ + 1;
  Reply rep = applyOp(op);
  passOn(op, rep);

  if (logOps_) LOG("%s key=%s idx=%llu client=%llu seq=%llu -> ACCEPTED (%s)", opName(op.type), op.key.c_str(),
      (unsigned long long)op.opIndex, (unsigned long long)op.clientId, (unsigned long long)op.seq,
      statusName(rep.status));
  resp.reply.status = Status::ACCEPTED;
  return resp;
}

ForwardResp ChainNode::onForward(const ForwardReq& req) {
  ForwardResp resp;
  const Op& op = req.op;
  std::lock_guard<std::mutex> g(mu_);
  if (req.viewNum != view_.num) {
    resp.status = Status::ERR_STALE_VIEW;
    return resp;
  }
  if (!synced_) {
    resp.status = Status::ERR_RETRY;
    return resp;
  }
  if (op.opIndex <= lastApplied_) {
    resp.status = Status::OK;
    return resp;
  }
  if (op.opIndex != lastApplied_ + 1) {
    resp.status = Status::ERR_RETRY;
    return resp;
  }
  Reply rep = applyOp(op);
  passOn(op, rep);
  if (logOps_) LOG("FWD %s key=%s idx=%llu -> applied (%s)", opName(op.type), op.key.c_str(), (unsigned long long)op.opIndex,
      statusName(rep.status));
  resp.status = Status::OK;
  return resp;
}

AckResp ChainNode::onAck(const AckReq& req) {
  AckResp resp;
  std::lock_guard<std::mutex> g(mu_);
  if (req.viewNum != view_.num) {
    resp.status = Status::ERR_STALE_VIEW;
    return resp;
  }
  pending_.erase(pending_.begin(), pending_.upper_bound(req.opIndex));
  if (!isHead()) scheduleAck(req.opIndex);
  resp.status = Status::OK;
  return resp;
}

NewViewResp ChainNode::onNewView(const NewViewReq& req) {
  std::lock_guard<std::mutex> g(mu_);
  if (req.view.shard == shard_ && req.view.num > view_.num) installView(req.view);
  NewViewResp resp;
  resp.status = Status::OK;
  resp.lastApplied = lastApplied_;
  return resp;
}

TransferResp ChainNode::onTransfer(const TransferReq& req) {
  TransferResp resp;
  std::lock_guard<std::mutex> g(mu_);
  if (req.viewNum != view_.num || !member_) {
    resp.status = Status::ERR_STALE_VIEW;
    return resp;
  }
  if (synced_) {
    resp.status = Status::OK;
    return resp;
  }
  kv_.load(req.kvBlob);
  dedup_.load(req.dedupBlob);
  lastApplied_ = req.lastApplied;
  logHash_ = req.logHash;
  storage_.writeSnapshot(req.kvBlob, req.dedupBlob, req.lastApplied, req.logHash);
  opsSinceSnapshot_ = 0;
  synced_ = true;
  outCv_.notify_all();
  if (isTail()) scheduleAck(lastApplied_);
  LOG("loaded snapshot: lastApplied=%llu keys=%zu, now synced", (unsigned long long)lastApplied_, kv_.size());
  resp.status = Status::OK;
  return resp;
}

WaitCommitResp ChainNode::onWaitCommit(const WaitCommitReq& req) {
  WaitCommitResp resp;
  {
    std::lock_guard<std::mutex> g(mu_);
    if (!synced_) {
      resp.reply.status = Status::ERR_RETRY;
      return resp;
    }
    if (!isTail()) {
      resp.reply.status = Status::ERR_WRONG_SERVER;
      return resp;
    }
    auto done = dedup_.lookup(req.clientId, req.seq);
    if (done) {
      resp.reply = *done;
      return resp;
    }
    waiters_.add(req.clientId, req.seq);
  }
  auto r = waiters_.wait(req.clientId, req.seq, static_cast<int>(req.waitMs));
  if (r) resp.reply = *r;
  else resp.reply.status = Status::ERR_RETRY;
  return resp;
}

DumpResp ChainNode::onDump(const DumpReq&) {
  std::lock_guard<std::mutex> g(mu_);
  DumpResp out;
  out.nodeId = id_;
  out.viewNum = view_.num;
  out.lastApplied = lastApplied_;
  out.stateHash = kv_.stateHash();
  out.numKeys = kv_.size();
  out.logHash = logHash_;
  out.pendingCount = pending_.size();
  return out;
}

void ChainNode::forwardLoop(const std::atomic<bool>& stop) {
  while (!stop) {
    Op op;
    NodeAddr succ;
    uint64_t viewNum;
    bool transfer = false;
    TransferReq tr;
    {
      std::unique_lock<std::mutex> lk(mu_);
      outCv_.wait_for(lk, std::chrono::milliseconds(100),
                      [&] { return !outQueue_.empty() || (needTransfer_ && synced_) || stop; });
      if (stop) break;
      int s = view_.successorOf(id_);
      if (s < 0) {
        outQueue_.clear();
        needTransfer_ = false;
        continue;
      }
      succ = cfg_.node(s).addr;
      viewNum = view_.num;
      if (needTransfer_ && synced_) {
        transfer = true;
        tr.viewNum = viewNum;
        tr.lastApplied = lastApplied_;
        tr.kvBlob = kv_.serialize();
        tr.dedupBlob = dedup_.serialize();
        tr.logHash = logHash_;
        while (!outQueue_.empty() && outQueue_.front().opIndex <= tr.lastApplied) outQueue_.pop_front();
      } else {
        if (outQueue_.empty()) continue;
        op = outQueue_.front();
      }
    }

    bool sent;
    bool ok;
    if (transfer) {
      TransferResp tresp;
      sent = rpc_.call(succ, tr, tresp, 5000);
      ok = sent && tresp.status == Status::OK;
      if (ok) {
        std::lock_guard<std::mutex> g(mu_);
        if (view_.num == viewNum) needTransfer_ = false;
        LOG("sent snapshot to node %d: lastApplied=%llu", (int)succ.id, (unsigned long long)tr.lastApplied);
        continue;
      }
    } else {
      ForwardReq req;
      req.viewNum = viewNum;
      req.op = op;
      ForwardResp resp;
      sent = rpc_.call(succ, req, resp, cfg_.rpcTimeoutMs());
      ok = sent && resp.status == Status::OK;
      if (ok) {
        std::lock_guard<std::mutex> g(mu_);
        if (!outQueue_.empty() && outQueue_.front().opIndex == op.opIndex) outQueue_.pop_front();
        continue;
      }
    }

    int waitMs = sent ? 5 : 50;
    std::unique_lock<std::mutex> lk(mu_);
    outCv_.wait_for(lk, std::chrono::milliseconds(waitMs), [&] { return view_.num != viewNum || stop; });
  }
}

void ChainNode::ackLoop(const std::atomic<bool>& stop) {
  while (!stop) {
    uint64_t n;
    NodeAddr pred;
    uint64_t viewNum;
    {
      std::unique_lock<std::mutex> lk(mu_);
      ackCv_.wait_for(lk, std::chrono::milliseconds(100), [&] { return ackToSend_ > ackSent_ || stop; });
      if (stop) break;
      if (ackToSend_ <= ackSent_) continue;
      int p = view_.predecessorOf(id_);
      if (p < 0) {
        ackSent_ = ackToSend_;
        continue;
      }
      n = ackToSend_;
      pred = cfg_.node(p).addr;
      viewNum = view_.num;
    }

    AckReq req;
    req.viewNum = viewNum;
    req.opIndex = n;
    AckResp resp;
    bool sent = rpc_.call(pred, req, resp, cfg_.rpcTimeoutMs());
    bool ok = sent && resp.status == Status::OK;

    if (ok) {
      std::lock_guard<std::mutex> g(mu_);
      if (n > ackSent_) ackSent_ = n;
    } else {
      int waitMs = sent ? 5 : 50;
      std::unique_lock<std::mutex> lk(mu_);
      ackCv_.wait_for(lk, std::chrono::milliseconds(waitMs), [&] { return view_.num != viewNum || stop; });
    }
  }
}

void ChainNode::pingLoop(const std::atomic<bool>& stop) {
  while (!stop) {
    PingReq req;
    {
      std::lock_guard<std::mutex> g(mu_);
      req.nodeId = id_;
      req.shard = shard_;
      req.viewNum = view_.num;
      req.lastApplied = lastApplied_;
    }
    PingResp resp;
    if (rpc_.call(cfg_.coordinator(), req, resp, cfg_.rpcTimeoutMs())) {
      std::lock_guard<std::mutex> g(mu_);
      if (resp.view.num > view_.num) installView(resp.view);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(cfg_.pingIntervalMs()));
  }
}

void ChainNode::run(const std::atomic<bool>& stop) {
  {
    std::lock_guard<std::mutex> g(mu_);
    recover();
    logSetRole(roleOf(view_, id_));
  }

  const NodeAddr& me = cfg_.node(id_).addr;
  srv_.reset(new RpcServer(me.port, cfg_.serverThreads()));

  srv_->handle<EchoReq, EchoResp>([this](const EchoReq& r) {
    EchoResp out;
    out.nodeId = id_;
    out.text = r.text;
    return out;
  });
  srv_->handle<ControlReq, ControlResp>([](const ControlReq& r) {
    FaultTable& ft = FaultTable::instance();
    switch (r.action) {
      case ControlAction::DROP:  ft.setDrop(r.peerId, r.value != 0); break;
      case ControlAction::DELAY: ft.setDelayMs(r.peerId, static_cast<int>(r.value)); break;
      case ControlAction::CLEAR: ft.clear(); break;
    }
    LOG("control: action=%d peer=%d value=%u", (int)r.action, r.peerId, r.value);
    return ControlResp{};
  });
  srv_->handle<ClientReq, ClientResp>([this](const ClientReq& r) { return onClient(r); });
  srv_->handle<WaitCommitReq, WaitCommitResp>([this](const WaitCommitReq& r) { return onWaitCommit(r); });
  srv_->handle<ForwardReq, ForwardResp>([this](const ForwardReq& r) { return onForward(r); });
  srv_->handle<AckReq, AckResp>([this](const AckReq& r) { return onAck(r); });
  srv_->handle<NewViewReq, NewViewResp>([this](const NewViewReq& r) { return onNewView(r); });
  srv_->handle<TransferReq, TransferResp>([this](const TransferReq& r) { return onTransfer(r); });
  srv_->handle<DumpReq, DumpResp>([this](const DumpReq& r) { return onDump(r); });

  srv_->start();
  LOG("server %d (shard %d) listening on port %u", id_, shard_, (unsigned)srv_->port());

  std::thread pinger([this, &stop] { pingLoop(stop); });
  std::thread forwarder([this, &stop] { forwardLoop(stop); });
  std::thread acker([this, &stop] { ackLoop(stop); });
  while (!stop) std::this_thread::sleep_for(std::chrono::milliseconds(200));
  outCv_.notify_all();
  ackCv_.notify_all();
  acker.join();
  forwarder.join();
  pinger.join();
  srv_->stop();
  LOG("shutting down");
}

}
