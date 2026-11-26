#include "common/types.h"

namespace shardkv {

const char* statusName(Status s) {
  switch (s) {
    case Status::OK: return "OK";
    case Status::ERR_NO_KEY: return "ERR_NO_KEY";
    case Status::ERR_WRONG_SERVER: return "ERR_WRONG_SERVER";
    case Status::ERR_RETRY: return "ERR_RETRY";
    case Status::ERR_STALE_VIEW: return "ERR_STALE_VIEW";
    case Status::ERR_BAD_REQUEST: return "ERR_BAD_REQUEST";
    case Status::ACCEPTED: return "ACCEPTED";
  }
  return "UNKNOWN";
}

const char* opName(OpType t) {
  switch (t) {
    case OpType::GET: return "GET";
    case OpType::PUT: return "PUT";
    case OpType::DEL: return "DEL";
  }
  return "UNKNOWN";
}

}  // namespace shardkv
