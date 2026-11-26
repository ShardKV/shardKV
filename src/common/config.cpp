#include "common/config.h"

#include <fstream>
#include <set>
#include <sstream>
#include <stdexcept>

namespace shardkv {

uint64_t fnv1a(const std::string& s) {
  uint64_t h = 14695981039346656037ULL;
  for (unsigned char c : s) {
    h ^= c;
    h *= 1099511628211ULL;
  }
  return h;
}

Config Config::fromFile(const std::string& path) {
  std::ifstream in(path);
  if (!in) throw std::runtime_error("cannot open config file: " + path);
  std::stringstream ss;
  ss << in.rdbuf();
  return fromString(ss.str());
}

static uint16_t parsePort(const std::string& s, int line) {
  int p = 0;
  try { p = std::stoi(s); } catch (...) { p = -1; }
  if (p <= 0 || p > 65535) throw std::runtime_error("line " + std::to_string(line) + ": bad port '" + s + "'");
  return static_cast<uint16_t>(p);
}

Config Config::fromString(const std::string& text) {
  Config c;
  bool haveCoord = false;
  std::istringstream in(text);
  std::string raw;
  int lineNo = 0;
  std::set<std::string> usedHostPort;

  while (std::getline(in, raw)) {
    lineNo++;
    std::string line = raw.substr(0, raw.find('#'));
    std::istringstream ls(line);
    std::vector<std::string> t;
    for (std::string w; ls >> w;) t.push_back(w);
    if (t.empty()) continue;
    auto fail = [&](const std::string& why) {
      throw std::runtime_error("cluster.conf line " + std::to_string(lineNo) + ": " + why + "  -> '" + raw + "'");
    };

    if (t[0] == "shards") {
      if (t.size() != 2) fail("expected: shards <K>");
      c.numShards_ = std::stoi(t[1]);
      if (c.numShards_ < 1) fail("shards must be >= 1");
    } else if (t[0] == "coordinator") {
      if (t.size() != 4) fail("expected: coordinator <id> <host> <port>");
      c.coordinator_ = NodeAddr{std::stoi(t[1]), t[2], parsePort(t[3], lineNo)};
      haveCoord = true;
      usedHostPort.insert(t[2] + ":" + t[3]);
    } else if (t[0] == "server" || t[0] == "spare") {
      if (t.size() != 6 || t[2] != "shard") fail("expected: " + t[0] + " <id> shard <k> <host> <port>");
      NodeInfo n;
      n.addr = NodeAddr{std::stoi(t[1]), t[4], parsePort(t[5], lineNo)};
      n.shard = std::stoi(t[3]);
      n.spare = (t[0] == "spare");
      if (c.nodes_.count(n.addr.id)) fail("duplicate node id " + t[1]);
      if (!usedHostPort.insert(t[4] + ":" + t[5]).second) fail("host:port already used");
      c.nodes_[n.addr.id] = n;
      if (!n.spare) c.chainOrder_[n.shard].push_back(n.addr.id);
    } else if (t[0] == "option") {
      if (t.size() != 3) fail("expected: option <name> <value>");
      c.options_[t[1]] = t[2];
    } else {
      fail("unknown keyword '" + t[0] + "'");
    }
  }

  if (!haveCoord) throw std::runtime_error("cluster.conf: missing 'coordinator' line");
  for (const auto& kv : c.nodes_)
    if (kv.second.shard < 0 || kv.second.shard >= c.numShards_)
      throw std::runtime_error("cluster.conf: node " + std::to_string(kv.first) + " has shard out of range");
  for (int s = 0; s < c.numShards_; s++)
    if (c.chainOrder_[s].empty())
      throw std::runtime_error("cluster.conf: shard " + std::to_string(s) + " has no servers");
  return c;
}

const NodeInfo& Config::node(int id) const {
  auto it = nodes_.find(id);
  if (it == nodes_.end()) throw std::runtime_error("unknown node id " + std::to_string(id));
  return it->second;
}

std::vector<int> Config::initialChain(int shard) const {
  auto it = chainOrder_.find(shard);
  return it == chainOrder_.end() ? std::vector<int>{} : it->second;
}

std::vector<int> Config::spares(int shard) const {
  std::vector<int> out;
  for (const auto& kv : nodes_)
    if (kv.second.spare && kv.second.shard == shard) out.push_back(kv.first);
  return out;
}

int Config::intOption(const std::string& name, int def) const {
  auto it = options_.find(name);
  return it == options_.end() ? def : std::stoi(it->second);
}

std::string Config::strOption(const std::string& name, const std::string& def) const {
  auto it = options_.find(name);
  return it == options_.end() ? def : it->second;
}

}