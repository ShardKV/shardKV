#include <iostream>
#include <map>
#include <random>
#include <string>
#include <vector>

#include "client/kvclient.h"
#include "common/args.h"
#include "common/config.h"

using namespace shardkv;

int main(int argc, char** argv) {
  try {
    Args args(argc, argv);
    Config cfg = Config::fromFile(args.required("config"));
    int ops = args.num("ops", 5000);
    int seed = args.num("seed", 1);
    int nshards = cfg.numShards();

    std::vector<std::string> keys;
    for (int i = 0; i < 200; i++) keys.push_back("key" + std::to_string(i));
    for (const auto& k : keys) {
      int s = shardOf(k, nshards);
      if (s < 0 || s >= nshards || s != shardOf(k, nshards)) {
        std::cout << "T1 FAIL routing: key " << k << " -> shard " << s << "\n";
        return 1;
      }
    }

    std::mt19937 rng(static_cast<unsigned>(seed));
    std::uniform_int_distribution<int> pickKey(0, (int)keys.size() - 1);
    std::uniform_int_distribution<int> pickOp(0, 99);
    KVClient kv(cfg);
    std::map<std::string, std::string> expect;
    std::vector<int> perShard(nshards, 0);
    int mismatches = 0;

    for (int i = 0; i < ops; i++) {
      const std::string& key = keys[pickKey(rng)];
      int r = pickOp(rng);
      perShard[shardOf(key, nshards)]++;
      Reply rep;
      std::string what, want;
      bool ok;

      if (r < 40) {
        std::string value = "v" + std::to_string(seed) + "_" + std::to_string(i);
        rep = kv.put(key, value);
        ok = rep.status == Status::OK;
        if (ok) expect[key] = value;
        what = "PUT";
        want = "OK";
      } else if (r < 80) {
        rep = kv.get(key);
        auto it = expect.find(key);
        if (it == expect.end()) {
          ok = rep.status == Status::ERR_NO_KEY;
          want = "ERR_NO_KEY";
        } else {
          ok = rep.status == Status::OK && rep.value == it->second;
          want = "OK " + it->second;
        }
        what = "GET";
      } else {
        rep = kv.del(key);
        bool had = expect.erase(key) > 0;
        ok = rep.status == (had ? Status::OK : Status::ERR_NO_KEY);
        what = "DEL";
        want = had ? "OK" : "ERR_NO_KEY";
      }

      if (!ok) {
        mismatches++;
        if (mismatches <= 10)
          std::cout << "  mismatch #" << i << ": " << what << " " << key << " got " << statusName(rep.status)
                    << (rep.value.empty() ? "" : " " + rep.value) << ", want " << want << "\n";
      }
    }

    std::cout << "ops per shard:";
    for (int s = 0; s < nshards; s++) std::cout << " " << s << "=" << perShard[s];
    std::cout << "\n";
    if (mismatches == 0) {
      std::cout << "T1 PASS " << ops << " ops\n";
      return 0;
    }
    std::cout << "T1 FAIL " << mismatches << " mismatches in " << ops << " ops\n";
    return 1;
  } catch (const std::exception& e) {
    std::cerr << "t1_check: " << e.what() << "\n";
    return 1;
  }
}
