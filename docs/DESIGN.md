# ShardKV — Sharded, Chain-Replicated Key-Value Store

CS 6650 final project, Team 4: Ankita Mandalam, Agilan Balaraman.

Keys are split into K static shards with FNV-1a. Each shard is replicated by a
chain of servers: writes enter at the **head**, propagate in order, and are
committed at the **tail**, which replies to the client; reads are served only by
the tail. A coordinator owns each shard's chain configuration (the view).

## Build and test

```bash
make            # release build -> build/
make test       # unit tests (codec, messages, config, transport)
make debug      # AddressSanitizer + UBSan -> build-debug/   (use while developing)
make tsan       # ThreadSanitizer          -> build-tsan/    (data races)
```

Requires g++ with C++17 (`g++ --version`). If unavailable: `make STD=c++14`.

## Run

```bash
# Everything on one machine:
scripts/start_cluster.sh cluster.local.conf
./build/echo_client --config cluster.local.conf          # every node reachable?
./build/echo_client --config cluster.local.conf --to 1 --count 2000 --threads 4
scripts/stop_cluster.sh cluster.local.conf

# Across Khoury hosts:
cp cluster.conf.example cluster.conf      # edit hosts and YOUR port range
scripts/check_env.sh cluster.conf         # compiler, ssh, /tmp, shared repo
scripts/start_cluster.sh cluster.conf
./build/echo_client --config cluster.conf
scripts/kill_node.sh cluster.conf 2       # kill -9 one server, confirm it stopped
scripts/start_node.sh cluster.conf 2      # start it (or a spare) again
scripts/collect_logs.sh cluster.conf      # gather logs into ./logs/<timestamp>/
scripts/stop_cluster.sh cluster.conf
```

Logs and data live on each host's local disk in `/tmp/shardkv-$USER/`
(never NFS: fsync on NFS is slow and unpredictable).

## Layout

| Path | Contents | Owner |
|---|---|---|
| `src/common/types.*` | Op, Reply, View, NodeAddr, Status | Ankita |
| `src/common/codec.*` | byte encoding, framing, socket frame I/O | Ankita |
| `src/common/messages.*` | every RPC message + pack/unpack | Agilan |
| `src/common/config.*` | cluster.conf parser, FNV-1a, shardOf | Ankita |
| `src/common/log.*` | thread-safe logging | Agilan |
| `src/transport/rpc_client.*`, `fault.*` | pooled RPC client, fault injection table | Ankita |
| `src/transport/rpc_server.*` | poller + worker-pool RPC server | Agilan |
| `src/coordinator/` | coordinator (views, ping, query, reconfig) | Ankita (week 2–3) |
| `src/server/` | chain node (forwarding, acks, pending list) | Ankita (week 2–3) |
| `src/server/commit_waiters.*` | tail: clients waiting for their write to commit | Agilan (week 2) |
| `src/kv/` | KVStore, Dedup | Agilan (week 2) |
| `src/storage/` | WAL, snapshots, recovery | Agilan (week 2) |
| `src/client/` | client library | Agilan (week 2) |
| `scripts/` | cluster control, environment check | Agilan |
| `tests/` | unit tests | owner of the module under test |

## Wire format

Every message is a frame: `[u32 len][u8 type][u64 reqId][payload]`, big-endian,
strings as `[u32 len][bytes]`. A reply carries its request's `reqId`.
Message types are listed in `src/common/codec.h`, fields in `src/common/messages.h`.

## Design decisions (fixed — change only by agreement)

1. **Client replies:** the **tail** replies to the client (professor's feedback;
   this is the difference from PA3's client-driven chain replication).
   A PUT/DEL goes to the head, which replies `ACCEPTED` once the op is applied,
   logged and queued for forwarding. The client then sends `WaitCommit(clientId, seq)`
   to the tail, which replies when it applies the op, or at once from its dedup
   table. On timeout the client refreshes the view, resends to the head with the
   same seq, and waits at the tail again. Acks travel back up the chain only to
   clear pending lists.
2. **Forwarding:** each node has one outbound queue and one forwarding thread,
   so ops leave in `opIndex` order.
3. **Operation indexes** start at 1 and are assigned only by the head.
4. **Ordering:** a node applies forwarded ops strictly in `opIndex` order;
   early ones are rejected and the sender resends in order, already-applied ones are acknowledged as OK (makes resends safe).
5. **Locks:** never hold a lock while making a network call.
6. **Timeouts:** RPC 500 ms, heartbeat every 100 ms, failure suspected after 1 s
   (all configurable with `option` lines in cluster.conf).
7. **Reads:** GET is answered only by the tail; other nodes return `ERR_WRONG_SERVER`.
8. **Retries:** clients retry with the same `(clientId, seq)`; every node keeps the dedup table.

## Git workflow

- Branch per task: `ankita/<topic>`, `agilan/<topic>`. Merge to `main` only after
  the other person reviews it, and only if `make test` passes.
- Commit your own work under your own name: contributions are graded.
- Milestone tags: `v0-setup`, `v1-chain`, `v2-failover`, `v3-final`.
