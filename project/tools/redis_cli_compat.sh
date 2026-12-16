#!/bin/bash
# MINE: talk to the script's JKCache (release build, port 6380) with the official redis-cli.
# Usage: redis_cli_compat.sh   (starts and stops its own JKCache)
cd "$(dirname "$0")/.."
./jkcache/target/release/jkcache > /dev/null 2>&1 &
PID=$!
for i in $(seq 1 50); do nc -z 127.0.0.1 6380 2>/dev/null && break; sleep 0.1; done
redis-cli --version
run() { printf "\$ redis-cli -p 6380"; printf " %q" "$@"; echo; redis-cli -p 6380 "$@" 2>&1; echo "  (exit $?)"; }
run PING
run SET name JK
run GET name
run INCR views
run INCR views
run EXISTS name views missing
run DBSIZE
run ECHO "hello world"
run SET message "$(printf 'line one\nline two')"
run GET message
run DEL name
run GET name
run TTL views
run -3 PING
run FLUSHDB
run DBSIZE
kill $PID
