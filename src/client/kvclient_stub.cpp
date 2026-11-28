#include "client/kvclient.h"

#include <random>

namespace shardkv {

KVClient::KVClient(const Config& cfg, uint64_t clientId) : cfg_(cfg), clientId_(clientId) {
  if (clientId_ == 0) clientId_ = std::random_device{}() | (uint64_t(std::random_device{}()) << 32);
}
Reply KVClient::put(const std::string& k, const std::string& v) { return execute(OpType::PUT, k, v); }
Reply KVClient::get(const std::string& k) { return execute(OpType::GET, k, ""); }
Reply KVClient::del(const std::string& k) { return execute(OpType::DEL, k, ""); }
Reply KVClient::execute(OpType, const std::string&, const std::string&) {
  return Reply{Status::ERR_RETRY, "KVClient not implemented"};
}
bool KVClient::refreshView(int) { return false; }

}
