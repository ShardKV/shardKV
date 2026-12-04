# ShardKV: a sharded, chain-replicated key-value store

CS 6650 final project, Team 4. ShardKV stores keys in K static shards (FNV-1a hash). Each shard is a chain of servers (head → middle → tail): writes enter at the head and travel down the chain, the tail replies once a write is committed, and reads are served by the tail. A coordinator holds each shard's chain and reconfigures it on failures and joins. Every server keeps a write-ahead log (WAL) with snapshots on its local disk, so data survives crashes. Design decisions are in `docs/DESIGN.md`.

Everything below runs on the **Khoury Linux cluster**. Commands are run from the project folder unless stated otherwise.

## 1. Requirements

All of these are already installed on Khoury Linux hosts:

- g++ with C++17 support (tested with GCC 8.5.0), GNU make, bash
- ssh between Khoury hosts (passwordless, set up in step 2.2)
- Python 3 with matplotlib (only for the plots; tested with matplotlib 3.3.4)

No third-party C++ libraries are used: only the C++17 standard library and POSIX sockets and threads.

## 2. Setup from scratch

### 2.1 Copy the code to Khoury and unzip it

The project must live in your **home directory**, which is shared (NFS) by all Khoury hosts, so every host sees the same binaries and scripts.

On **your own machine**, copy the submitted zip to Khoury:

```bash
scp shardkv.zip <your-username>@login.khoury.northeastern.edu:~/
```

Then log in, move to a cluster host, and unzip:

```bash
ssh <your-username>@login.khoury.northeastern.edu
ssh linux-075.khoury.northeastern.edu
mkdir -p ~/cs6650
mv ~/shardkv.zip ~/cs6650/
cd ~/cs6650
unzip shardkv.zip
cd shardkv
ls
```

`ls` should show `Makefile`, `README.md`, `src/`, `scripts/`, `tools/`, `tests/`, `docs/` and the `cluster.*.conf` files. All later commands run from this `shardkv` folder.

### 2.2 Passwordless ssh between Khoury hosts

The scripts start servers on several hosts over ssh, so ssh must not ask for a password or a host-key confirmation.

```bash
ls ~/.ssh/id_ed25519 || ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
chmod 700 ~/.ssh && chmod 600 ~/.ssh/authorized_keys
for n in 071 072 073 074 075 076 077 078 079 080 081 082 083 084 085; do
  ssh -o StrictHostKeyChecking=accept-new -o BatchMode=yes linux-$n.khoury.northeastern.edu hostname
done
```

Each host should print its name with no prompt. If a host fails, pick a different free host in section 3.

### 2.3 Build and run the unit tests

```bash
make
make test
```

`make test` must end with `59 passed, 0 failed`. Always run `make` before `make test` (`make test` builds only the test binary). Optional AddressSanitizer build: `make debug && ./build-debug/unit_tests`.

## Reproduce everything with one script

After the setup in section 2 (and section 3 if you need different hosts or ports), one script runs every step of this README in order: build and unit tests, environment check, all correctness tests T1 to T6, the experiments, and the plots.

```bash
tmux new -s repro
scripts/reproduce.sh quick
scripts/reproduce.sh full
```

- `quick` (about 30 minutes): 2 runs of each test and the quick experiment pass. Use it to check that everything works.
- `full` (about 2 hours): 5 runs of each test, the full experiments (30 s runs, 3 repetitions) and the plots.

The script ends with a summary: one `X/X runs passed` line per test, and the number of experiment runs with errors (expected `0`). All output is saved in `docs/results/reproduce-<date>-<time>/`. Earlier experiment results are kept: each rerun renames the old `e1.csv`, `e2.csv` and `e3.csv` with a timestamp before writing new ones.

Sections 4 to 6 below describe each step on its own.

## 3. Hosts and ports: change these if you are not the original author

The configs in this folder use our hosts (`linux-071` to `linux-085`) and our port range **22000–22099**. You only need to change these if a host is down or busy, or if a server fails to start because its port is already in use by another user (the file `/tmp/shardkv-$USER/logs/node<ID>.out` on that host then shows `bind() failed on port`).

**Change the port range** (for example to 23000–23099) in all Khoury configs:

```bash
sed -i -E 's/ 220([0-9][0-9])$/ 230\1/' cluster.*.khoury.conf
sed -i 's/^PORT_BASE=22000$/PORT_BASE=23000/' scripts/run_experiments.sh
```

**Change hosts:** edit the host names in the `cluster.*.khoury.conf` files, and the `COORD_HOST`, `SERVER_HOSTS` and `CLIENT_HOSTS` lines at the top of `scripts/run_experiments.sh`. Check that hosts are free with `uptime` (load near 0).

**Check the environment** (the compiler, passwordless ssh to every host, a writable `/tmp` on each host, and that each host can see the project folder):

```bash
scripts/check_env.sh cluster.t2.khoury.conf
```

### Config file format

```
shards 1
coordinator 0 linux-075.khoury.northeastern.edu 22000
server 1 shard 0 linux-076.khoury.northeastern.edu 22001
server 2 shard 0 linux-077.khoury.northeastern.edu 22002
server 3 shard 0 linux-078.khoury.northeastern.edu 22003
spare  4 shard 0 linux-079.khoury.northeastern.edu 22004
option fsync 1
```

Servers of a shard form its chain in the order listed (first is the head). Options: `fsync` (1 = flush the WAL on every write, default 1), `log_ops` (per-operation log lines, default 1), `snapshot_every` (default 20000), `server_threads` (default 64).

| Config | Use |
| --- | --- |
| `cluster.t1x2.khoury.conf` | 2 shards, 1 server each (T1 routing) |
| `cluster.t2.khoury.conf` | 1 shard, 3-node chain (T1–T3, T5, T6) |
| `cluster.t4.khoury.conf` | 3-node chain plus a spare (T4) |
| `cluster.*.local.conf` | the same layouts on one machine, for development |

## 4. Running the system by hand

```bash
scripts/start_cluster.sh cluster.t2.khoury.conf --fresh
./build/kvcli --config cluster.t2.khoury.conf --put apple --value red
./build/kvcli --config cluster.t2.khoury.conf --get apple
./build/kvcli --config cluster.t2.khoury.conf --del apple
./build/kvctl --config cluster.t2.khoury.conf --check
scripts/stop_cluster.sh cluster.t2.khoury.conf
```

- `--fresh` wipes the servers' data directories first; without it, servers recover their previous data from their WALs.
- `kvctl --check` prints every node's last applied index, state hash and log hash, and reports `CONSISTENT` if all replicas are identical. Other `kvctl` actions: `--dump`, `--fail <id>` (remove a stopped node), `--join <id>` (add a node at the tail).
- Logs: `/tmp/shardkv-$USER/logs/node<ID>.log` on each host; `scripts/collect_logs.sh <conf> <name>` gathers them.
- Data: `/tmp/shardkv-$USER/data/node<ID>/` on each host (local disk, not NFS).

## 5. Correctness tests T1–T6

Each script starts a fresh cluster for every run, checks the pass condition, and prints `X/Y runs passed` at the end. The results in the report used 20 runs each; 5 runs give a quicker check. Long runs are best started inside `tmux` (`tmux new -s tests`, detach with Ctrl+B then D, reattach with `tmux attach -t tests`).

| Test | Command | About (5 runs) |
| --- | --- | --- |
| T1 basic KV and sharding | `scripts/t1_basic.sh cluster.t1x2.khoury.conf 5` | 1 min |
| T2 replication and ordering | `scripts/t2_replication.sh cluster.t2.khoury.conf 5` | 2 min |
| T3 failover (head, middle, tail) | `scripts/t3_failover.sh cluster.t2.khoury.conf head 5` (also `middle`, `tail`) | 3 min each |
| T4 join (spare, restarted node) | `scripts/t4_join.sh cluster.t4.khoury.conf spare 5` (also `restart`) | 3 min each |
| T5 full-shard restart | `scripts/t5_restart.sh cluster.t2.khoury.conf 5` | 4 min |
| T6 retry deduplication | `scripts/t6_dedup.sh cluster.t2.khoury.conf live 5` (also `restart`) | 1 min each |

All of them in one go, saving the output:

```bash
mkdir -p docs/results/rerun
scripts/t1_basic.sh cluster.t1x2.khoury.conf 5 2>&1 | tee docs/results/rerun/t1.txt
scripts/t2_replication.sh cluster.t2.khoury.conf 5 2>&1 | tee docs/results/rerun/t2.txt
for r in head middle tail; do scripts/t3_failover.sh cluster.t2.khoury.conf $r 5 2>&1 | tee docs/results/rerun/t3_$r.txt; done
for m in spare restart; do scripts/t4_join.sh cluster.t4.khoury.conf $m 5 2>&1 | tee docs/results/rerun/t4_$m.txt; done
scripts/t5_restart.sh cluster.t2.khoury.conf 5 2>&1 | tee docs/results/rerun/t5.txt
for m in live restart; do scripts/t6_dedup.sh cluster.t2.khoury.conf $m 5 2>&1 | tee docs/results/rerun/t6_$m.txt; done
grep -h "runs passed" docs/results/rerun/*.txt
```

The last line should print ten lines, all `5/5 runs passed`.

## 6. Experiments E1–E3 (distributed, one command)

`scripts/run_experiments.sh` deploys everything itself: it builds the code, checks the hosts, writes each configuration to `experiments/configs/`, and for every run starts a fresh cluster across the server hosts, runs the load generator on the two client hosts in parallel, collects the results over ssh, and stops the cluster. Coordinator: `linux-075`; servers: 12 hosts (`linux-071`–`078` except 075, and `081`–`085`), one server per host; clients: `linux-079` and `linux-080`.

```bash
tmux new -s exp
scripts/run_experiments.sh all --quick
scripts/run_experiments.sh all 2>&1 | tee docs/results/experiments_run.log
python3 scripts/plot_results.py
```

- `--quick` runs every setting once for 5 seconds (about 15 minutes) and writes to `docs/results/experiments-quick/`; use it first to check the setup.
- The full run (30 s runs, 3 repetitions, 117 runs) takes about 80 minutes and writes to `docs/results/experiments/`: `e1.csv`, `e2.csv`, `e3.csv`, `host_load.txt`, and each client's raw result and log in `raw/`. Run one experiment with `scripts/run_experiments.sh e1` (or `e2`, `e3`).
- `plot_results.py` writes the report's plots to `docs/results/plots/`.

| Experiment | What it varies |
| --- | --- |
| E1 performance | 1–32 client threads; 50/50 and 95/5 read/write; uniform and Zipfian keys; 3-node chain, fsync off |
| E2 scalability | 1, 2, 4 shards (3-node chains), 16 client threads per shard |
| E3 replication and durability cost | chain length 1, 2, 3; fsync on and off; 1 and 8 client threads; 100% writes |

## 7. Saved results

| Folder | Contents |
| --- | --- |
| `docs/results/final/` | Final T1–T6 run on the submitted code |
| `docs/results/t*_khoury*.txt` | 20-run results for each test, recorded when each test was built |
| `docs/results/experiments/` | Final E1–E3 results |
| `docs/results/experiments-before-fix/` | E1–E3 before the two performance fixes, for comparison |
| `docs/results/plots/` | Plots used in the report |

## 8. Troubleshooting

- **A script stopped half-way:** run `scripts/stop_cluster.sh <conf>` to stop any servers left on the hosts, then rerun.
- **`bind() failed on port …`:** the port is in use, often by another user; change the port range (section 3).
- **`Host key verification failed`:** run the host-key loop in section 2.2 for that host.
- **Results missing right after a run on another host:** NFS caching; the experiment script already avoids it by fetching results over ssh.
- **Long runs stop when you disconnect:** start them inside `tmux`.
