#include <atomic>
#include <csignal>
#include <iostream>

#include "common/args.h"
#include "common/config.h"
#include "common/log.h"
#include "server/chain_node.h"
#include "storage/storage.h"

using namespace shardkv;

static std::atomic<bool> g_stop{false};
static void onSignal(int) { g_stop = true; }

int main(int argc, char** argv) {
  try {
    Args args(argc, argv);
    int id = std::stoi(args.required("id"));
    Config cfg = Config::fromFile(args.required("config"));
    logInit(id, "SERVER", args.str("log"));

    StubStorage storage;
    ChainNode node(id, cfg, storage);

    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);
    node.run(g_stop);
  } catch (const std::exception& e) {
    std::cerr << "server: " << e.what() << "\n";
    return 1;
  }
  return 0;
}
