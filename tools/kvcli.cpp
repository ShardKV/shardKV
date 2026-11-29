#include <iostream>

#include "client/kvclient.h"
#include "common/args.h"
#include "common/config.h"

using namespace shardkv;

int main(int argc, char** argv) {
  try {
    Args args(argc, argv);
    Config cfg = Config::fromFile(args.required("config"));
    KVClient kv(cfg);
    Reply r;
    if (args.has("put")) r = kv.put(args.str("put"), args.required("value"));
    else if (args.has("get")) r = kv.get(args.str("get"));
    else if (args.has("del")) r = kv.del(args.str("del"));
    else {
      std::cerr << "usage: kvcli --config FILE (--put KEY --value V | --get KEY | --del KEY)\n";
      return 2;
    }
    std::cout << statusName(r.status);
    if (!r.value.empty()) std::cout << " " << r.value;
    std::cout << "\n";
    return (r.status == Status::OK || r.status == Status::ERR_NO_KEY) ? 0 : 1;
  } catch (const std::exception& e) {
    std::cerr << "kvcli: " << e.what() << "\n";
    return 1;
  }
}
