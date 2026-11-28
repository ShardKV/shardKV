#include <atomic>
#include <csignal>
#include <iostream>
#include <thread>

#include "common/args.h"
#include "common/config.h"
#include "common/log.h"
#include "common/messages.h"
#include "transport/rpc_server.h"

using namespace shardkv;

static std::atomic<bool> g_stop{false};
static void onSignal(int) { g_stop = true; }

int main(int argc, char** argv) {
  try {
    Args args(argc, argv);
    Config cfg = Config::fromFile(args.required("config"));
    const NodeAddr& me = cfg.coordinator();
    logInit(me.id, "COORD", args.str("log"));

    RpcServer srv(me.port, cfg.serverThreads());
    srv.handle<EchoReq, EchoResp>([&me](const EchoReq& r) {
      EchoResp out;
      out.nodeId = me.id;
      out.text = r.text;
      return out;
    });

    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);
    srv.start();
    LOG("coordinator listening on port %u; %d shard(s)", (unsigned)srv.port(), cfg.numShards());
    for (int s = 0; s < cfg.numShards(); s++) {
      std::string chain;
      for (int n : cfg.initialChain(s)) chain += std::to_string(n) + " ";
      LOG("shard %d initial chain (head..tail): %s", s, chain.c_str());
    }
    while (!g_stop) std::this_thread::sleep_for(std::chrono::milliseconds(200));
    srv.stop();
  } catch (const std::exception& e) {
    std::cerr << "coordinator: " << e.what() << "\n";
    return 1;
  }
  return 0;
}
