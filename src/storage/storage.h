#pragma once
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "common/types.h"

namespace shardkv {

struct Recovered {
  std::string kvBlob;
  std::string dedupBlob;
  uint64_t snapshotIndex = 0;  
  uint64_t logHash = 0;        
  std::vector<Op> walOps;      
  uint64_t lastViewNum = 0;
};

class Storage {
 public:
  virtual ~Storage() = default;
  virtual void append(const Op& op) = 0;  
  virtual void sync() = 0;                
  
  virtual void writeSnapshot(const std::string& kvBlob, const std::string& dedupBlob, uint64_t opIndex,
                             uint64_t logHash) = 0;
  virtual void writeMeta(uint64_t viewNum) = 0;
  virtual Recovered recover() = 0;
};

class StubStorage : public Storage {
 public:
  void append(const Op& op) override { ops_.push_back(op); }
  void sync() override {}
  void writeSnapshot(const std::string& kv, const std::string& dd, uint64_t idx, uint64_t logHash) override {
    r_.kvBlob = kv; r_.dedupBlob = dd; r_.snapshotIndex = idx; r_.logHash = logHash; ops_.clear();
  }
  void writeMeta(uint64_t viewNum) override { r_.lastViewNum = viewNum; }
  Recovered recover() override { Recovered r = r_; r.walOps = ops_; return r; }

 private:
  Recovered r_;
  std::vector<Op> ops_;
};

std::unique_ptr<Storage> makeFileStorage(const std::string& dir, bool fsyncOn);

}
