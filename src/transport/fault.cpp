#include "transport/fault.h"

namespace shardkv {

FaultTable& FaultTable::instance() {
  static FaultTable t;
  return t;
}
void FaultTable::setDrop(int peerId, bool on) {
  std::lock_guard<std::mutex> g(mu_);
  drop_[peerId] = on;
}
void FaultTable::setDelayMs(int peerId, int ms) {
  std::lock_guard<std::mutex> g(mu_);
  delay_[peerId] = ms;
}
void FaultTable::clear() {
  std::lock_guard<std::mutex> g(mu_);
  drop_.clear();
  delay_.clear();
}
bool FaultTable::shouldDrop(int peerId) const {
  std::lock_guard<std::mutex> g(mu_);
  auto it = drop_.find(peerId);
  return it != drop_.end() && it->second;
}
int FaultTable::delayMs(int peerId) const {
  std::lock_guard<std::mutex> g(mu_);
  auto it = delay_.find(peerId);
  return it == delay_.end() ? 0 : it->second;
}

}