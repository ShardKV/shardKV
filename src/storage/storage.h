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
  uint64_t snapshotIndex = 0;  // last opIndex covered by the snapshot
  std::vector<Op> walOps;      // valid WAL records after the snapshot, in order
  uint64_t lastViewNum = 0;
};

class Storage {
 public:
  virtual ~Storage() = default;
  virtual void append(const Op& op) = 0;  // buffers a WAL record, not durable until sync()
  virtual void sync() = 0;                // makes appended records durable
  // Atomically replaces the snapshot and truncates the WAL up to opIndex.
  virtual void writeSnapshot(const std::string& kvBlob, const std::string& dedupBlob, uint64_t opIndex) = 0;
  virtual void writeMeta(uint64_t viewNum) = 0;
  virtual Recovered recover() = 0;
};

class StubStorage : public Storage {
 public:
  void append(const Op& op) override { ops_.push_back(op); }
  void sync() override {}
  void writeSnapshot(const std::string& kv, const std::string& dd, uint64_t idx) override {
    r_.kvBlob = kv; r_.dedupBlob = dd; r_.snapshotIndex = idx; ops_.clear();
  }
  void writeMeta(uint64_t viewNum) override { r_.lastViewNum = viewNum; }
  Recovered recover() override { Recovered r = r_; r.walOps = ops_; return r; }

 private:
  Recovered r_;
  std::vector<Op> ops_;
};

}