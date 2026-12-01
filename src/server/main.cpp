#include <atomic>
#include <csignal>
#include <cstdlib>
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

    const char* user = std::getenv("USER");
    std::string dir = args.str("data", std::string("/tmp/shardkv-") + (user ? user : "user") + "/data/node" +
                                           std::to_string(id));
    bool fsyncOn = cfg.intOption("fsync", 1) != 0;
    auto storage = makeFileStorage(dir, fsyncOn);
    LOG("storage: %s (fsync %s)", dir.c_str(), fsyncOn ? "on" : "off");

    ChainNode node(id, cfg, *storage);
    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);
    node.run(g_stop);
  } catch (const std::exception& e) {
    std::cerr << "server: " << e.what() << "\n";
    return 1;
  }
  return 0;
}
