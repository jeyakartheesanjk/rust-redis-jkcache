# JKCache: the script's server, V2, and the tests behind the video

| path | what |
|---|---|
| `jkcache/` | **SCRIPT.** The script's Rust server (sections 1–7 of `src/main.rs`, run through `cargo fmt`), `client.py`, `concurrent_test.py` and `benchmark.py`, all verbatim. It listens on 127.0.0.1:6380 and compiles with 0 warnings |
| `jkcache-v2/` | **V2 (mine).** The script's server with the two bugs fixed: a hard 64-byte header cap, and an `accept()` error never stopping the server, plus a client limit derived from the open-file limit (as Redis does). It also adds items from the script's own roadmap: batched replies for pipelining, a sharded store (`--shards`), binary-safe keys, strict INCR parsing, Ctrl-C shutdown and 6 unit tests. Port 6381 |
| `tools/resp.py` | a stdlib-only RESP client and a `Server` context manager that starts and stops each server (optionally with a lower open-file limit) |
| `tools/edge_cases.py` | 24 protocol and command edge cases, run against V1, a throwaway Redis and V2 |
| `tools/redis_cli_compat.sh` | the real `redis-cli` against JKCache |
| `tools/robustness.py` | the header flood (a 1 GiB header line with no CRLF) and the open-file limit test (limit 256, 300 idle clients) |
| `tools/bench.py` | `redis-benchmark` (plain and pipelined `-P 16`) plus the script's Python benchmark, with server CPU time, 5 rounds |
| `tools/memory_restart.py` | bytes per key for 1,000,000 keys, and a restart (JKCache keeps nothing in memory across restarts) |
| `run_all.sh` | re-runs everything into `../results` |

## Run

```bash
cd jkcache && cargo run                       # the script's server on 127.0.0.1:6380
python3 client.py                             # in another terminal
redis-cli -p 6380 SET name JK

cd ../jkcache-v2 && cargo test --release
cargo run --release -- --port 6381 --shards 16
```

## Safety notes

- The tests start their own servers on ports 6380, 6381 and 6390, and stop them afterwards. The Redis on 6390 runs
  with `--save ""` and `--appendonly no`, so it writes nothing to disk.
- A Redis you already run on 6379 is never touched.
- `robustness.py` makes V1 buffer about 800 MB of RAM on purpose, then stops it.
- Both servers listen on 127.0.0.1 only and have no authentication. Do not expose them on a network.
