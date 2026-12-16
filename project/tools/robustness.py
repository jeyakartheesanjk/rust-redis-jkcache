"""MINE: two robustness tests, run against the script's JKCache and Redis 8.2.2 (and V2 when built).

1. header flood: one client sends "*" and then 1 GiB of digits with no CRLF. The script checks MAX_LINE_BYTES (64)
   only after read_line() returns, so the whole line is buffered first. Server RSS is sampled every 64 MiB.
2. file-descriptor limit: the server runs with RLIMIT_NOFILE = 256 (macOS's default soft limit for apps started by
   launchd; see `launchctl limit maxfiles`). One client stores a key, then 300 idle clients connect.

Usage: robustness.py OUT.json [v1] [redis] [v2]
"""
import json
import tempfile
import socket
import sys
import time

from resp import (V1_RELEASE, V1_PORT, V2_RELEASE, V2_PORT, REDIS_PORT, Server, clean, connect, encode,
                  read_reply, redis_cmd, rss_mb)

CHUNK = 1024 * 1024
TOTAL_MB = 1024
LOGDIR = tempfile.gettempdir()


def header_flood(name, cmd, port):
    with Server(cmd, port) as srv:
        base = rss_mb(srv.pid)
        s = socket.create_connection(("127.0.0.1", port))
        samples, sent, err = [(0, round(base, 1))], 0, None
        t0 = time.perf_counter()
        try:
            s.sendall(b"*")
            for mb in range(1, TOTAL_MB + 1):
                s.sendall(b"1" * CHUNK)
                sent = mb
                if mb % 64 == 0:
                    time.sleep(0.05)
                    samples.append((mb, round(rss_mb(srv.pid), 1)))
        except (BrokenPipeError, ConnectionResetError) as e:
            err = type(e).__name__
        secs = time.perf_counter() - t0
        time.sleep(0.3)
        peak = max(r for _, r in samples)
        # what did the server say?
        s.settimeout(1)
        try:
            reply = s.recv(200).decode(errors="replace")
        except OSError as e:
            reply = f"<{type(e).__name__}>"
        s.close()
        time.sleep(0.5)
        after_close = rss_mb(srv.pid) if srv.alive() else None
        # is it still serving?
        ok = False
        if srv.alive():
            c, f = connect(port)
            c.sendall(encode("PING"))
            ok = read_reply(f) == b"+PONG\r\n"
            c.close()
        return {"server": name, "sent_mb": sent, "send_error": err, "seconds": round(secs, 2),
                "rss_base_mb": round(base, 1), "rss_peak_mb": peak, "rss_after_close_mb": after_close and round(
                    after_close, 1), "samples": samples, "reply": reply.strip(), "still_serves_ping": ok}


def fd_limit(name, cmd, port, nofile=256, clients=300):
    log = f"{LOGDIR}/fd_{port}.log"
    with Server(cmd, port, log=log, nofile=nofile) as srv:
        c0, f0 = connect(port)
        c0.sendall(encode("SET", "important", "do not lose me"))
        first = read_reply(f0)
        socks, died_at, rejected, refused = [], None, 0, 0
        for i in range(1, clients + 1):
            try:
                s = socket.create_connection(("127.0.0.1", port), timeout=1)
                socks.append(s)
            except OSError:
                refused += 1
            time.sleep(0.002)
            if not srv.alive() and died_at is None:
                died_at = i
        time.sleep(0.5)
        # how many of the idle clients got an error reply (Redis says "max number of clients reached")?
        for s in socks:
            s.settimeout(0.05)
            try:
                d = s.recv(100)
                if d.startswith(b"-"):
                    rejected += 1
            except OSError:
                pass
        alive = srv.alive()
        exit_code = srv.p.poll()
        survived = None
        if alive:
            c0.settimeout(2)
            c0.sendall(encode("GET", "important"))
            survived = (read_reply(f0) or b"").decode(errors="replace")
        else:
            try:
                connect(port, timeout=1)
                survived = "<port still open?>"
            except OSError as e:
                survived = f"<cannot connect: {type(e).__name__}>"
        for s in socks:
            s.close()
        c0.close()
    text = clean(open(log, errors="replace").read())
    lines = [ln for ln in text.splitlines() if ln.strip()]
    return {"server": name, "nofile": nofile, "clients": clients, "set_reply": first.decode().strip(),
            "server_died_at_client": died_at, "server_alive": alive, "exit_code": exit_code,
            "clients_rejected_with_error": rejected, "connects_refused": refused,
            "get_important_after": survived, "server_log_head": lines[:6], "server_log_tail": lines[-4:], "server_log_lines": len(lines)}


SERVERS = {"v1": ("JKCache (script, release)", [V1_RELEASE], V1_PORT),
           "redis": ("Redis 8.2.2", redis_cmd(), REDIS_PORT),
           "v2": ("JKCache V2 (mine)", [V2_RELEASE, "--port", str(V2_PORT)], V2_PORT)}

if __name__ == "__main__":
    out = {"header_flood": [], "fd_limit": []}
    for key in sys.argv[2:] or ["v1", "redis"]:
        name, cmd, port = SERVERS[key]
        hf = header_flood(name, cmd, port)
        out["header_flood"].append(hf)
        print(f"[header flood] {name}: sent {hf['sent_mb']} MiB ({hf['send_error']}), RSS {hf['rss_base_mb']} -> "
              f"peak {hf['rss_peak_mb']} MiB, after close {hf['rss_after_close_mb']}, reply {hf['reply']!r}, "
              f"still serves PING: {hf['still_serves_ping']}")
        fd = fd_limit(name, cmd, port)
        out["fd_limit"].append(fd)
        print(f"[fd limit 256] {name}: died at client {fd['server_died_at_client']}, alive {fd['server_alive']}, "
              f"exit {fd['exit_code']}, rejected {fd['clients_rejected_with_error']}, "
              f"GET important -> {fd['get_important_after']!r}")
        print("   log:", *fd["server_log_tail"], sep="\n      ")
    json.dump(out, open(sys.argv[1], "w"), indent=1)
