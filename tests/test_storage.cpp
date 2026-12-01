#include <sys/stat.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <string>

#include "storage/storage.h"
#include "test_framework.h"

using namespace shardkv;

static std::string tempDir() {
  char t[] = "/tmp/shardkv-test-XXXXXX";
  char* d = mkdtemp(t);
  if (!d) throw TestFailure{"mkdtemp failed"};
  return d;
}

static void removeDir(const std::string& d) {
  int rc = std::system(("rm -rf " + d).c_str());
  (void)rc;
}

static Op mkOp(uint64_t i) {
  Op op;
  op.clientId = 7;
  op.seq = i;
  op.opIndex = i;
  op.type = OpType::PUT;
  op.key = "k" + std::to_string(i);
  op.value = "v" + std::to_string(i);
  return op;
}

static void writeOps(Storage& s, uint64_t from, uint64_t to) {
  for (uint64_t i = from; i <= to; i++) s.append(mkOp(i));
  s.sync();
}

static long fileSize(const std::string& path) {
  struct stat st;
  return stat(path.c_str(), &st) == 0 ? (long)st.st_size : -1;
}

TEST(storage_roundtrip) {
  std::string d = tempDir();
  {
    auto s = makeFileStorage(d, true);
    writeOps(*s, 1, 100);
  }
  auto s = makeFileStorage(d, true);
  Recovered r = s->recover();
  CHECK_EQ(r.walOps.size(), 100u);
  CHECK_EQ(r.walOps.front().opIndex, 1u);
  CHECK_EQ(r.walOps.back().opIndex, 100u);
  CHECK_EQ(r.walOps[41].key, "k42");
  CHECK_EQ(r.walOps[41].value, "v42");
  removeDir(d);
}

TEST(storage_torn_tail) {
  std::string d = tempDir();
  {
    auto s = makeFileStorage(d, false);
    writeOps(*s, 1, 10);
  }
  long size = fileSize(d + "/wal");
  CHECK(size > 0);
  CHECK(truncate((d + "/wal").c_str(), size - 3) == 0);
  {
    auto s = makeFileStorage(d, false);
    Recovered r = s->recover();
    CHECK_EQ(r.walOps.size(), 9u);
    CHECK_EQ(r.walOps.back().opIndex, 9u);
    writeOps(*s, 10, 10);
  }
  auto s = makeFileStorage(d, false);
  Recovered r = s->recover();
  CHECK_EQ(r.walOps.size(), 10u);
  for (size_t i = 0; i < r.walOps.size(); i++) CHECK_EQ(r.walOps[i].opIndex, i + 1);
  removeDir(d);
}

TEST(storage_bad_crc) {
  std::string d = tempDir();
  {
    auto s = makeFileStorage(d, false);
    writeOps(*s, 1, 10);
  }
  long size = fileSize(d + "/wal");
  FILE* f = std::fopen((d + "/wal").c_str(), "r+b");
  CHECK(f != nullptr);
  std::fseek(f, size / 2, SEEK_SET);
  int c = std::fgetc(f);
  std::fseek(f, size / 2, SEEK_SET);
  std::fputc(c ^ 0xFF, f);
  std::fclose(f);
  auto s = makeFileStorage(d, false);
  Recovered r = s->recover();
  CHECK(r.walOps.size() > 0);
  CHECK(r.walOps.size() < 10);
  for (size_t i = 0; i < r.walOps.size(); i++) CHECK_EQ(r.walOps[i].opIndex, i + 1);
  removeDir(d);
}

TEST(storage_snapshot_then_ops) {
  std::string d = tempDir();
  {
    auto s = makeFileStorage(d, false);
    writeOps(*s, 1, 50);
    s->writeSnapshot("KV", "DD", 50, 777);
    writeOps(*s, 51, 70);
    s->writeMeta(4);
  }
  auto s = makeFileStorage(d, false);
  Recovered r = s->recover();
  CHECK_EQ(r.snapshotIndex, 50u);
  CHECK_EQ(r.logHash, 777u);
  CHECK_EQ(r.kvBlob, "KV");
  CHECK_EQ(r.dedupBlob, "DD");
  CHECK_EQ(r.lastViewNum, 4u);
  CHECK_EQ(r.walOps.size(), 20u);
  CHECK_EQ(r.walOps.front().opIndex, 51u);
  removeDir(d);
}

TEST(storage_ignores_tmp_snapshot) {
  std::string d = tempDir();
  {
    auto s = makeFileStorage(d, false);
    writeOps(*s, 1, 10);
    s->writeSnapshot("A", "", 10, 1);
  }
  FILE* f = std::fopen((d + "/snapshot.tmp").c_str(), "wb");
  CHECK(f != nullptr);
  std::fputs("garbage from a crash", f);
  std::fclose(f);
  auto s = makeFileStorage(d, false);
  Recovered r = s->recover();
  CHECK_EQ(r.kvBlob, "A");
  CHECK_EQ(r.snapshotIndex, 10u);
  CHECK(r.walOps.empty());
  removeDir(d);
}

TEST(storage_empty_dir) {
  std::string d = tempDir();
  auto s = makeFileStorage(d + "/new/node1", false);
  Recovered r = s->recover();
  CHECK_EQ(r.snapshotIndex, 0u);
  CHECK(r.walOps.empty());
  CHECK(r.kvBlob.empty());
  removeDir(d);
}
