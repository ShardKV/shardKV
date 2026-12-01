#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <stdexcept>
#include <string>

#include "common/codec.h"
#include "common/crc32.h"
#include "common/log.h"
#include "common/messages.h"
#include "storage/storage.h"

namespace shardkv {

namespace {

void makeDirs(const std::string& dir) {
  std::string cur;
  for (size_t i = 0; i < dir.size(); i++) {
    cur.push_back(dir[i]);
    if (dir[i] == '/' || i + 1 == dir.size()) ::mkdir(cur.c_str(), 0755);
  }
}

bool readFile(const std::string& path, std::string& out) {
  FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) return false;
  out.clear();
  char buf[65536];
  size_t n;
  while ((n = std::fread(buf, 1, sizeof(buf), f)) > 0) out.append(buf, n);
  std::fclose(f);
  return true;
}

void writeFileAll(int fd, const std::string& data) {
  size_t done = 0;
  while (done < data.size()) {
    ssize_t r = ::write(fd, data.data() + done, data.size() - done);
    if (r < 0) {
      if (errno == EINTR) continue;
      throw std::runtime_error(std::string("storage write failed: ") + std::strerror(errno));
    }
    done += static_cast<size_t>(r);
  }
}

void fsyncDir(const std::string& dir) {
  int fd = ::open(dir.c_str(), O_RDONLY);
  if (fd >= 0) {
    ::fsync(fd);
    ::close(fd);
  }
}

void replaceFile(const std::string& dir, const std::string& name, const std::string& data, bool doFsync) {
  std::string tmp = dir + "/" + name + ".tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) throw std::runtime_error("cannot write " + tmp + ": " + std::strerror(errno));
  writeFileAll(fd, data);
  if (doFsync) ::fsync(fd);
  ::close(fd);
  if (::rename(tmp.c_str(), (dir + "/" + name).c_str()) != 0)
    throw std::runtime_error("rename failed for " + tmp + ": " + std::strerror(errno));
  if (doFsync) fsyncDir(dir);
}

std::string encodeRecord(const Op& op) {
  Writer p;
  encodeOp(p, op);
  const std::string& payload = p.payload();
  Writer h;
  h.u32(static_cast<uint32_t>(payload.size()));
  h.u32(crc32(payload));
  return h.payload() + payload;
}

class FileStorage : public Storage {
 public:
  FileStorage(const std::string& dir, bool fsyncOn) : dir_(dir), fsync_(fsyncOn) { makeDirs(dir_); }
  ~FileStorage() override {
    if (walFd_ >= 0) ::close(walFd_);
  }

  void append(const Op& op) override { buf_ += encodeRecord(op); }

  void sync() override {
    if (buf_.empty()) return;
    openWal();
    writeFileAll(walFd_, buf_);
    buf_.clear();
    if (fsync_) ::fsync(walFd_);
  }

  void writeSnapshot(const std::string& kvBlob, const std::string& dedupBlob, uint64_t opIndex,
                     uint64_t logHash) override {
    sync();
    Writer b;
    b.u64(opIndex);
    b.u64(logHash);
    b.str(kvBlob);
    b.str(dedupBlob);
    const std::string& body = b.payload();
    Writer h;
    h.u32(crc32(body));
    replaceFile(dir_, "snapshot", h.payload() + body, fsync_);
    openWal();
    if (::ftruncate(walFd_, 0) != 0) throw std::runtime_error("cannot truncate wal");
    if (fsync_) ::fsync(walFd_);
  }

  void writeMeta(uint64_t viewNum) override {
    Writer w;
    w.u64(viewNum);
    replaceFile(dir_, "meta", w.payload(), fsync_);
  }

  Recovered recover() override {
    Recovered r;

    std::string snap;
    if (readFile(dir_ + "/snapshot", snap) && snap.size() >= 4) {
      try {
        Reader h(snap);
        uint32_t crc = h.u32();
        std::string body = snap.substr(4);
        if (crc == crc32(body)) {
          Reader b(body);
          r.snapshotIndex = b.u64();
          r.logHash = b.u64();
          r.kvBlob = b.str();
          r.dedupBlob = b.str();
        } else {
          LOG("storage: snapshot CRC mismatch, ignoring it");
        }
      } catch (const CodecError&) {
        LOG("storage: snapshot unreadable, ignoring it");
      }
    }

    std::string meta;
    if (readFile(dir_ + "/meta", meta) && meta.size() >= 8) {
      Reader m(meta);
      r.lastViewNum = m.u64();
    }

    std::string wal;
    readFile(dir_ + "/wal", wal);
    size_t pos = 0;
    while (pos + 8 <= wal.size()) {
      std::string hdr = wal.substr(pos, 8);
      Reader h(hdr);
      uint32_t len = h.u32();
      uint32_t crc = h.u32();
      if (len == 0 || len > kMaxFrameBytes || pos + 8 + len > wal.size()) break;
      std::string payload = wal.substr(pos + 8, len);
      if (crc32(payload) != crc) break;
      Op op;
      try {
        Reader p(payload);
        op = decodeOp(p);
      } catch (const CodecError&) {
        break;
      }
      if (op.opIndex > r.snapshotIndex) r.walOps.push_back(op);
      pos += 8 + len;
    }
    if (pos < wal.size()) {
      LOG("storage: torn or corrupt WAL record at offset %zu of %zu, truncating", pos, wal.size());
      if (::truncate((dir_ + "/wal").c_str(), static_cast<off_t>(pos)) != 0)
        throw std::runtime_error("cannot truncate torn wal");
    }
    return r;
  }

 private:
  void openWal() {
    if (walFd_ >= 0) return;
    walFd_ = ::open((dir_ + "/wal").c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (walFd_ < 0) throw std::runtime_error("cannot open wal in " + dir_ + ": " + std::strerror(errno));
  }

  std::string dir_;
  bool fsync_;
  int walFd_ = -1;
  std::string buf_;
};

}

std::unique_ptr<Storage> makeFileStorage(const std::string& dir, bool fsyncOn) {
  return std::unique_ptr<Storage>(new FileStorage(dir, fsyncOn));
}

}
