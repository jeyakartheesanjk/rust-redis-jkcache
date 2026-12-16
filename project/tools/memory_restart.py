"""MINE: memory per key, and what a restart does.

1. memory: 1,000,000 SETs of "key:N" -> "value-N" (sent pipelined, 1,000 per write), then server RSS.
2. restart: store 3 keys, stop the server, start it again, ask DBSIZE (the script says data is lost: it has no
   persistence; Redis here also runs with persistence off, so this is only shown for JKCache).

Usage: memory_restart.py OUT.json
"""
import json
import sys
import time

from resp import (V1_RELEASE, V1_PORT, V2_RELEASE, V2_PORT, REDIS_PORT, Server, connect, encode, read_reply,
                  redis_cmd, rss_mb)

N, BATCH = 1_000_000, 1000


def fill(port):
    s, f = connect(port, timeout=30)
    t0 = time.perf_counter()
    for start in range(0, N, BATCH):
        s.sendall(b"".join(encode("SET", f"key:{i}", f"value-{i}") for i in range(start, start + BATCH)))
        for _ in range(BATCH):
            assert read_reply(f) == b"+OK\r\n"
    secs = time.perf_counter() - t0
    s.sendall(encode("DBSIZE"))
    size = int(read_reply(f)[1:-2])
    s.close()
    return secs, size


def memory(name, cmd, port):
    with Server(cmd, port) as srv:
        base = rss_mb(srv.pid)
        secs, size = fill(port)
        time.sleep(0.5)
        rss = rss_mb(srv.pid)
    payload = sum(len(f"key:{i}") + len(f"value-{i}") for i in range(N)) / 1e6
    return {"server": name, "keys": size, "fill_seconds": round(secs, 2), "rss_start_mb": round(base, 1),
            "rss_after_mb": round(rss, 1), "payload_mb": round(payload, 1),
            "bytes_per_key": round((rss - base) * 1024 * 1024 / size, 1)}


def restart(name, cmd, port):
    with Server(cmd, port):
        s, f = connect(port)
        for k in ("user:1001", "session:abc123", "page:home:views"):
            s.sendall(encode("SET", k, "x")); read_reply(f)
        s.sendall(encode("DBSIZE")); before = read_reply(f).decode().strip()
        s.close()
    with Server(cmd, port):
        s, f = connect(port)
        s.sendall(encode("DBSIZE")); after = read_reply(f).decode().strip()
        s.close()
    return {"server": name, "dbsize_before_restart": before, "dbsize_after_restart": after}


if __name__ == "__main__":
    servers = [("JKCache (script, release)", [V1_RELEASE], V1_PORT),
               ("JKCache V2 (mine)", [V2_RELEASE, "--port", str(V2_PORT)], V2_PORT),
               ("Redis 8.2.2", redis_cmd(), REDIS_PORT)]
    out = {"memory": [memory(*s) for s in servers], "restart": restart(*servers[0])}
    json.dump(out, open(sys.argv[1], "w"), indent=1)
    for m in out["memory"]:
        print(f"{m['server']:28} {m['keys']:,} keys in {m['fill_seconds']} s, RSS {m['rss_start_mb']} -> "
              f"{m['rss_after_mb']} MB, {m['bytes_per_key']} bytes/key (payload {m['payload_mb']} MB)")
    print("restart:", out["restart"])
