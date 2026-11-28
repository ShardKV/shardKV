
| Item | Value |
|---|---|
| g++ version | g++ (GCC) 8.5.0 20210514 (Red Hat 8.5.0-28) |
| C++17 supported | yes |
| Repo path (NFS, same on every host) | ~/cs6650/shardkv |
| Development hosts | linux-075, linux-076, linux-077, linux-078 (.khoury.northeastern.edu) |
| Ankita's ports | 21000–21099 |
| Agilan's ports | 22000–22099 |
| Run directory (local disk) | /tmp/shardkv-$USER |

## One-time ssh setup (each person)

    ssh-keygen -t ed25519            # press Enter for no passphrase
    cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
    chmod 600 ~/.ssh/authorized_keys
    ssh <another-host> hostname      # must print the name with no password prompt
                                     # (answer "yes" to the host-key question once per host)

## Notes

- Hosts are shared with other students: always run `scripts/stop_cluster.sh` when done.
- Performance runs: late evening, 3–5 repetitions, report mean and variability.

## Network baseline (echo, 4 threads x 2000 calls, Step 10 smoke test)

| Path | p50 | p99 | Throughput |
|---|---|---|---|
| Same host (localhost) | 188 us | 575 us | ~16,600 req/s |
| linux-075 -> linux-076 | 327 us | 625 us | ~11,800 req/s |
- Sanitizers: only AddressSanitizer works on Khoury (libubsan and libtsan aren't installed), so make debug uses ASan only and make tsan doesn't link.
