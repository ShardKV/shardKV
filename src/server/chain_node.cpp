#include "server/chain_node.h"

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
  view_.num = 1;
  view_.shard = shard_;
  view_.chain = cfg.initialChain(shard_);
  snapshotEvery_ = static_cast<uint64_t>(cfg.intOption("snapshot_every", 20000));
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
  bool wasHead = isHead();
  bool wasTail = isTail();

  view_ = v;
  int newSucc = view_.successorOf(id_);
  int newPred = view_.predecessorOf(id_);
  logSetRole(roleOf(view_, id_));
  LOG("installed view %llu chain (head..tail): %s", (unsigned long long)view_.num, chainStr(view_).c_str());
  storage_.writeMeta(view_.num);
  outCv_.notify_all();
  ackCv_.notify_all();

  if (view_.indexOf(id_) < 0) {
    LOG("not in the chain any more");
    waiters_.failAll();
    outQueue_.clear();
    return;
  }
  if (wasTail) waiters_.failAll();
  if (!wasHead && isHead()) LOG("became head, next index %llu", (unsigned long long)(lastApplied_ + 1));

  if (!wasTail && isTail()) {
    LOG("became tail: committing %zu pending ops up to index %llu", pending_.size(),
        (unsigned long long)lastApplied_);
    pending_.clear();
    outQueue_.clear();
    scheduleAck(lastApplied_);
  } else if (newSucc != oldSucc && newSucc >= 0) {
    LOG("new successor %d: resending %zu pending ops", newSucc, pending_.size());
    outQueue_.clear();
    for (const auto& p : pending_) outQueue_.push_back(p.second);
    outCv_.notify_one();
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

  LOG("%s key=%s idx=%llu client=%llu seq=%llu -> ACCEPTED (%s)", opName(op.type), op.key.c_str(),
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
  LOG("FWD %s key=%s idx=%llu -> applied (%s)", opName(op.type), op.key.c_str(), (unsigned long long)op.opIndex,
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

WaitCommitResp ChainNode::onWaitCommit(const WaitCommitReq& req) {
  WaitCommitResp resp;
  {
    std::lock_guard<std::mutex> g(mu_);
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
    {
      std::unique_lock<std::mutex> lk(mu_);
      outCv_.wait_for(lk, std::chrono::milliseconds(100), [&] { return !outQueue_.empty() || stop; });
      if (stop) break;
      if (outQueue_.empty()) continue;
      int s = view_.successorOf(id_);
      if (s < 0) {
        outQueue_.clear();
        continue;
      }
      op = outQueue_.front();
      succ = cfg_.node(s).addr;
      viewNum = view_.num;
    }

    ForwardReq req;
    req.viewNum = viewNum;
    req.op = op;
    ForwardResp resp;
    bool sent = rpc_.call(succ, req, resp, cfg_.rpcTimeoutMs());
    bool ok = sent && resp.status == Status::OK;
    int waitMs = sent ? 5 : 50;

    if (ok) {
      std::lock_guard<std::mutex> g(mu_);
      if (!outQueue_.empty() && outQueue_.front().opIndex == op.opIndex) outQueue_.pop_front();
    } else {
      std::unique_lock<std::mutex> lk(mu_);
      outCv_.wait_for(lk, std::chrono::milliseconds(waitMs), [&] { return view_.num != viewNum || stop; });
    }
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
    int waitMs = sent ? 5 : 50;

    if (ok) {
      std::lock_guard<std::mutex> g(mu_);
      if (n > ackSent_) ackSent_ = n;
    } else {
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

}
