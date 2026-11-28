#include <atomic>
#include <csignal>
#include <iostream>
#include <thread>

#include "common/args.h"
#include "common/config.h"
#include "common/log.h"
#include "common/messages.h"
#include "transport/fault.h"
#include "transport/rpc_server.h"

using namespace shardkv;

static std::atomic<bool> g_stop{false};
static void onSignal(int) { g_stop = true; }

int main(int argc, char** argv) {
  try {
    Args args(argc, argv);
    int id = std::stoi(args.required("id"));
    Config cfg = Config::fromFile(args.required("config"));
    const NodeInfo& me = cfg.node(id);
    logInit(id, "SERVER", args.str("log"));

    RpcServer srv(me.addr.port, cfg.serverThreads());

    srv.handle<EchoReq, EchoResp>([id](const EchoReq& r) {
      EchoResp out;
      out.nodeId = id;
      out.text = r.text;
      return out;
    });

    srv.handle<ControlReq, ControlResp>([](const ControlReq& r) {
      FaultTable& ft = FaultTable::instance();
      switch (r.action) {
        case ControlAction::DROP:  ft.setDrop(r.peerId, r.value != 0); break;
        case ControlAction::DELAY: ft.setDelayMs(r.peerId, static_cast<int>(r.value)); break;
        case ControlAction::CLEAR: ft.clear(); break;
      }
      LOG("control: action=%d peer=%d value=%u", (int)r.action, r.peerId, r.value);
      return ControlResp{};
    });

    srv.handle<DumpReq, DumpResp>([id](const DumpReq&) {
      DumpResp out;
      out.nodeId = id;
      return out;
    });

    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);
    srv.start();
    LOG("server %d (shard %d) listening on port %u", id, me.shard, (unsigned)srv.port());
    while (!g_stop) std::this_thread::sleep_for(std::chrono::milliseconds(200));
    LOG("shutting down");
    srv.stop();
  } catch (const std::exception& e) {
    std::cerr << "server: " << e.what() << "\n";
    return 1;
  }
  return 0;
}
