#!/bin/bash
# Re-runs every recorded result in ../results (about 15 minutes on an M1 Pro).
# Needs: Rust (cargo), python3, and Homebrew's redis (redis-server, redis-cli, redis-benchmark).
# Ports used: 6380 (the script's JKCache), 6381 (V2), 6390 (a throwaway Redis with persistence off).
# A Redis you already run on 6379 is never touched.
set -e
cd "$(dirname "$0")"
R="$(cd .. && pwd)/results"
P="$(pwd)"
clean() { sed -e "s|$P/|project/|g" -e "s|$HOME|~|g"; }

# 1. the script, as written
(cd jkcache && cargo fmt && { echo '$ cargo check'; cargo check 2>&1; } | clean > $R/02_cargo_check.txt)
(cd jkcache && cargo build --release 2>&1 | clean > $R/07_build_release.txt)
(cd jkcache && cargo run > $R/03_server_stdout.txt 2> $R/03_server_stderr.txt &)
for i in $(seq 1 100); do nc -z 127.0.0.1 6380 2>/dev/null && break; sleep 0.3; done
(cd jkcache && { echo '$ python3 client.py'; python3 client.py; } > $R/04_client.txt 2>&1)
(cd jkcache && { echo '$ python3 concurrent_test.py'; /usr/bin/time -p python3 concurrent_test.py; } > $R/05_concurrent.txt 2>&1)
(cd jkcache && for t in 1 2 3; do echo "--- trial $t"; python3 benchmark.py --operations 10000; done > $R/06_benchmark_script_debug.txt 2>&1)
kill "$(lsof -nP -tiTCP:6380 -sTCP:LISTEN)"
clean < $R/03_server_stderr.txt > $R/03.tmp && mv $R/03.tmp $R/03_server_stderr.txt

# 2. V2 (mine)
(cd jkcache-v2 && cargo fmt && { echo '$ cargo test'; cargo test --release 2>&1; cargo build --release 2>&1; } | clean > $R/11_v2_tests.txt)

# 3. my tests (each starts and stops its own servers)
cd tools
python3 edge_cases.py $R/08_edge_cases.json v1 redis v2 > $R/08_edge_cases.txt
./redis_cli_compat.sh > $R/09_redis_cli_compat.txt 2>&1
python3 robustness.py $R/10_robustness.json v1 redis v2 > $R/10_robustness.txt
python3 - <<'EOF' > $R/10b_v2_accept_error.txt
import json, robustness
from resp import V2_RELEASE, V2_PORT
r = robustness.fd_limit("JKCache V2, --max-clients 10000 (forces accept() errors)",
                        [V2_RELEASE, "--port", str(V2_PORT), "--max-clients", "10000"], V2_PORT)
json.dump(r, open("../../results/10b_v2_accept_error.json", "w"), indent=1)
for k, v in r.items():
    print(f"{k}: {v}")
EOF
python3 bench.py $R/12_benchmark.json 5 > $R/12_benchmark.txt
python3 memory_restart.py $R/13_memory_restart.json > $R/13_memory_restart.txt
(cd ../jkcache && cargo audit 2>&1; cd ../jkcache-v2 && cargo audit 2>&1) | clean > $R/14_cargo_audit.txt || true
echo "all results written to results/"
