"""MINE: the same edge cases sent to JKCache (the script's server, unchanged) and to Redis 8.2.2.

Each case opens a fresh connection, sends raw bytes, and records every reply plus whether the server closed the
connection. Usage: edge_cases.py OUT.json   (servers are started and stopped here)
"""
import json
import socket
import sys
import threading
import time

from resp import (V1_RELEASE, V1_PORT, V2_RELEASE, V2_PORT, REDIS_PORT, Server, connect, encode, read_reply, redis_cmd)

I64_MAX = 2 ** 63 - 1
TAMIL = "நன்றி".encode()          # 5 characters, 15 UTF-8 bytes

CASES = [
    # (group, label, raw bytes to send, number of replies to read)
    ("script", "SET message 'hello world'", encode("SET", "message", "hello world") + encode("GET", "message"), 2),
    ("script", "value with a newline", encode("SET", "message", "line one\r\nline two") + encode("GET", "message"), 2),
    ("binary", "all 256 byte values", encode("SET", "bin", bytes(range(256))) + encode("GET", "bin"), 2),
    ("binary", "UTF-8 value (5 chars, 15 bytes)", encode("SET", "thanks", TAMIL) + encode("GET", "thanks"), 2),
    ("binary", "empty value", encode("SET", "empty", "") + encode("GET", "empty"), 2),
    ("binary", "non-UTF-8 key", encode("SET", b"\xff\xfe", "x") + encode("EXISTS", b"\xff\xfe")
     + encode("DEL", b"\xff\xfe"), 3),
    ("commands", "PING with a message", encode("PING", "hi"), 1),
    ("commands", "lower-case command", encode("set", "a", "1") + encode("get", "a"), 2),
    ("commands", "unknown command", encode("NOSUCHCMD"), 1),
    ("commands", "SET with no value", encode("SET", "a"), 1),
    ("commands", "DEL / EXISTS counting", encode("SET", "a", "1") + encode("EXISTS", "a", "a", "nope")
     + encode("DEL", "a", "a"), 3),
    ("incr", "INCR on text", encode("SET", "t", "abc") + encode("INCR", "t"), 2),
    ("incr", "INCR at i64 max", encode("SET", "big", I64_MAX) + encode("INCR", "big"), 2),
    ("incr", "INCR on '+5'", encode("SET", "p", "+5") + encode("INCR", "p"), 2),
    ("incr", "INCR on '007'", encode("SET", "z", "007") + encode("INCR", "z"), 2),
    ("incr", "INCR on ' 5' (leading space)", encode("SET", "s", " 5") + encode("INCR", "s"), 2),
    ("protocol", "pipelined: 3 commands in one write", encode("PING") + encode("SET", "k", "v") + encode("GET", "k"),
     3),
    ("protocol", "inline command 'PING' (no RESP)", b"PING\r\n", 1),
    ("protocol", "empty array *0, then PING", b"*0\r\n" + encode("PING"), 1),
    ("protocol", "negative bulk length", b"*1\r\n$-5\r\n", 1),
    ("protocol", "array of 129 items", encode(*(["EXISTS"] + ["k"] * 128)), 1),
    ("protocol", "bulk of 1 MiB + 1 byte", encode("SET", "huge", b"x" * (1024 * 1024 + 1)), 1),
    ("protocol", "missing CRLF after bulk", b"*1\r\n$4\r\nPINGxx", 1),
    ("protocol", "header longer than 64 bytes", b"*" + b"0" * 70 + b"1\r\n$4\r\nPING\r\n", 1),
]


def run_case(port, raw, n):
    s, f = connect(port, timeout=2.0)
    replies, closed = [], False
    try:
        s.sendall(raw)
        for _ in range(n):
            r = read_reply(f)
            if r is None:
                closed = True
                break
            replies.append(r)
        if not closed:
            s.settimeout(0.3)
            try:
                closed = s.recv(1) == b""
            except socket.timeout:
                closed = False
    except socket.timeout:
        replies.append(b"<no reply after 2 s: still waiting for more bytes>")
    except (ConnectionResetError, BrokenPipeError) as e:
        closed = True
        replies.append(f"<{type(e).__name__}>".encode())
    finally:
        s.close()
    return replies, closed


def incr_race(port, clients=20, each=500):
    s, f = connect(port)
    s.sendall(encode("DEL", "race")); read_reply(f)
    errors = []

    def worker():
        c, cf = connect(port)
        for _ in range(each):
            c.sendall(encode("INCR", "race"))
            r = read_reply(cf)
            if not r.startswith(b":"):
                errors.append(r)
        c.close()

    t0 = time.perf_counter()
    ts = [threading.Thread(target=worker) for _ in range(clients)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    dt = time.perf_counter() - t0
    s.sendall(encode("GET", "race"))
    final = read_reply(f)
    s.close()
    return {"clients": clients, "each": each, "expected": clients * each, "final": int(final.split(b"\r\n")[1]),
            "errors": len(errors), "seconds": round(dt, 3)}


def show(b):
    b = b if isinstance(b, bytes) else b.encode()
    return b if len(b) <= 120 else b[:60] + f"...<{len(b)} bytes>...".encode() + b[-20:]


def run_all(name, cmd, port):
    out = {"server": name, "cases": [], "incr_race": None}
    with Server(cmd, port) as srv:
        for group, label, raw, n in CASES:
            replies, closed = run_case(port, raw, n)
            out["cases"].append({"group": group, "label": label,
                                 "replies": [show(r).decode("utf-8", "backslashreplace") for r in replies],
                                 "full_ok": None, "closed": closed, "server_alive": srv.alive() and True})
        # binary round trip check, done separately so the JSON stays readable
        s, f = connect(port)
        s.sendall(encode("SET", "bin", bytes(range(256))) + encode("GET", "bin"))
        read_reply(f)
        got = read_reply(f)
        out["binary_roundtrip_ok"] = got == b"$256\r\n" + bytes(range(256)) + b"\r\n"
        s.close()
        out["incr_race"] = incr_race(port)
        out["alive_at_end"] = srv.alive()
    return out


if __name__ == "__main__":
    servers = {"v1": ("JKCache (script, release)", [V1_RELEASE], V1_PORT),
               "redis": ("Redis 8.2.2", redis_cmd(), REDIS_PORT),
               "v2": ("JKCache V2 (mine)", [V2_RELEASE, "--port", str(V2_PORT)], V2_PORT)}
    res = [run_all(*servers[k]) for k in (sys.argv[2:] or ["v1", "redis", "v2"])]
    json.dump(res, open(sys.argv[1], "w"), indent=1, ensure_ascii=False)
    for i, (g, label, _, _) in enumerate(CASES):
        print(f"\n[{g}] {label}")
        for r in res:
            c = r["cases"][i]
            print(f"   {r['server'][:10]:11} {' | '.join(x.strip() for x in c['replies'])!s:.150}"
                  f"{'   [connection closed]' if c['closed'] else ''}")
    for r in res:
        print(f"\n{r['server']}: binary round trip {r['binary_roundtrip_ok']}, INCR race {r['incr_race']}, "
              f"alive at end {r['alive_at_end']}")
