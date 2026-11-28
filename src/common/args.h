#pragma once
#include <map>
#include <stdexcept>
#include <string>

namespace shardkv {

class Args {
 public:
  Args(int argc, char** argv) {
    for (int i = 1; i < argc; i++) {
      std::string a = argv[i];
      if (a.rfind("--", 0) != 0) throw std::runtime_error("unexpected argument: " + a);
      std::string name = a.substr(2);
      if (i + 1 < argc && std::string(argv[i + 1]).rfind("--", 0) != 0) m_[name] = argv[++i];
      else m_[name] = "1";
    }
  }
  bool has(const std::string& n) const { return m_.count(n) > 0; }
  std::string str(const std::string& n, const std::string& def = "") const {
    auto it = m_.find(n);
    return it == m_.end() ? def : it->second;
  }
  int num(const std::string& n, int def) const { return has(n) ? std::stoi(str(n)) : def; }
  std::string required(const std::string& n) const {
    if (!has(n)) throw std::runtime_error("missing required argument --" + n);
    return str(n);
  }

 private:
  std::map<std::string, std::string> m_;
};

}
