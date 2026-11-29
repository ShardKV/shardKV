#include "server/chain_node.h"

#include <chrono>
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

ChainNode::ChainNode(int id, const Config& cfg, Storage& storage)
    : id_(id), shard_(cfg.node(id).shard), cfg_(cfg), storage_(storage) {
  view_.num = 1;
  view_.shard = shard_;
  view_.chain = cfg.initialChain(shard_);
}

void ChainNode::recover() {
  Recovered r = storage_.recover();
  kv_.load(r.kvBlob);
  dedup_.load(r.dedupBlob);
  lastApplied_ = r.snapshotIndex;
  for (const Op& op : r.walOps) {
    Reply rep = kv_.apply(op);
    dedup_.record(op.clientId, op.seq, rep);
    lastApplied_ = op.opIndex;
  }
  LOG("recovered: lastApplied=%llu keys=%zu", (unsigned long long)lastApplied_, kv_.size());
}

void ChainNode::installView(const View& v) {
  bool wasTail = isTail();
  view_ = v;
  if (wasTail && !isTail()) waiters_.failAll();
  logSetRole(roleOf(view_, id_));
  LOG("installed view %llu", (unsigned long long)view_.num);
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
  Reply rep = kv_.apply(op);
  storage_.append(op);
  storage_.sync();
  dedup_.record(op.clientId, op.seq, rep);
  lastApplied_ = op.opIndex;
  if (isTail()) waiters_.notify(op.clientId, op.seq, rep);

  LOG("%s key=%s idx=%llu client=%llu seq=%llu -> ACCEPTED (%s)", opName(op.type), op.key.c_str(),
      (unsigned long long)op.opIndex, (unsigned long long)op.clientId, (unsigned long long)op.seq,
      statusName(rep.status));
  resp.reply.status = Status::ACCEPTED;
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
  return out;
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
  srv_->handle<DumpReq, DumpResp>([this](const DumpReq& r) { return onDump(r); });

  srv_->start();
  LOG("server %d (shard %d) listening on port %u", id_, shard_, (unsigned)srv_->port());

  std::thread pinger([this, &stop] { pingLoop(stop); });
  while (!stop) std::this_thread::sleep_for(std::chrono::milliseconds(200));
  pinger.join();
  srv_->stop();
  LOG("shutting down");
}

}
