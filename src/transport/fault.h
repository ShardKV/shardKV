#pragma once
#include <map>
#include <mutex>

namespace shardkv {

class FaultTable {
 public:
  static FaultTable& instance();
  void setDrop(int peerId, bool on);
  void setDelayMs(int peerId, int ms);
  void clear();
  bool shouldDrop(int peerId) const;
  int delayMs(int peerId) const;

 private:
  mutable std::mutex mu_;
  std::map<int, bool> drop_;
  std::map<int, int> delay_;
};

}