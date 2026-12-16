"""MINE: the fair comparison the script describes (Appendix: "For a fair Redis comparison") but does not run.

Rules followed: same machine, same clients for every server, same command mix and sizes, same connection
counts, loopback only, fresh server per run plus one warm-up, rounds interleaved across servers, median reported,
versions recorded, persistence off for Redis (--save "" --appendonly no) since JKCache has none.

Part A: the script's own benchmark.py (Python, 1 connection, sequential SET), run unchanged except for PORT.
Part B: redis-benchmark (C client, 50 connections, random keys) for SET and GET, without and with pipelining.
Server CPU time is read with ps before and after each run.

Usage: bench.py OUT.json [rounds]
"""
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from statistics import median

from resp import (ROOT, V1_DEBUG, V1_RELEASE, V1_PORT, V2_RELEASE, V2_PORT, REDIS_PORT, Server, redis_cmd)

SCRIPT_BENCH = (ROOT / "jkcache/benchmark.py").read_text()
SERVERS = [
    ("JKCache script, debug (cargo run)", [V1_DEBUG], V1_PORT),
    ("JKCache script, release", [V1_RELEASE], V1_PORT),
    ("JKCache V2, 16 shards", [V2_RELEASE, "--port", V2_PORT, "--shards", "16"], V2_PORT),
    ("JKCache V2, 1 shard", [V2_RELEASE, "--port", V2_PORT, "--shards", "1"], V2_PORT),
    ("Redis 8.2.2", redis_cmd(), REDIS_PORT),
]
RB = [  # (label, args)
    ("SET, 50 clients", ["-t", "set", "-n", "300000", "-c", "50", "-r", "100000"]),
    ("GET, 50 clients", ["-t", "get", "-n", "300000", "-c", "50", "-r", "100000"]),
    ("SET, 50 clients, pipeline 16", ["-t", "set", "-n", "2000000", "-c", "50", "-r", "100000", "-P", "16"]),
    ("GET, 50 clients, pipeline 16", ["-t", "get", "-n", "2000000", "-c", "50", "-r", "100000", "-P", "16"]),
]


def cpu_seconds(pid):
    t = subprocess.run(["ps", "-o", "cputime=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    parts = [float(x) for x in t.split(":")]
    return sum(v * 60 ** i for i, v in enumerate(reversed(parts)))


def script_benchmark(port, path):
    out = subprocess.run([sys.executable, path, "--operations", "10000"], capture_output=True, text=True,
                         check=True).stdout
    g = lambda k: float(re.search(k + r": ([\d.]+)", out).group(1))
    return {"ops": g("Throughput"), "avg_ms": g("Average latency"), "p95_ms": g("P95 latency"), "raw": out}


def redis_benchmark(port, args):
    out = subprocess.run(["redis-benchmark", "-p", str(port), "--csv", *args], capture_output=True, text=True,
                         check=True).stdout
    row = [ln for ln in out.splitlines() if ln.startswith('"SET"') or ln.startswith('"GET"')][0]
    vals = [v.strip('"') for v in row.split(",")]
    return {"rps": float(vals[1]), "avg_ms": float(vals[2]), "p50_ms": float(vals[4]), "p99_ms": float(vals[6])}


def main(out_path, rounds):
    paths = {}
    for _, _, port in SERVERS:
        f = tempfile.NamedTemporaryFile("w", suffix=".py", delete=False,
                                        dir=tempfile.gettempdir())
        f.write(SCRIPT_BENCH.replace("PORT = 6380", f"PORT = {port}"))
        f.close()
        paths[port] = f.name
    res = {name: {"script_bench": [], **{lab: [] for lab, _ in RB}} for name, _, _ in SERVERS}
    t0 = time.time()
    for r in range(rounds):
        for name, cmd, port in SERVERS:
            with Server(cmd, port) as srv:
                script_benchmark(port, paths[port])           # warm-up, discarded
                res[name]["script_bench"].append(script_benchmark(port, paths[port]))
                for lab, args in RB:
                    c0 = cpu_seconds(srv.pid)
                    w0 = time.perf_counter()
                    m = redis_benchmark(port, args)
                    m["wall_s"] = round(time.perf_counter() - w0, 3)
                    m["server_cpu_s"] = round(cpu_seconds(srv.pid) - c0, 2)
                    n = int(args[args.index("-n") + 1])
                    m["ops_per_server_cpu_s"] = round(n / m["server_cpu_s"]) if m["server_cpu_s"] > 0 else None
                    res[name][lab].append(m)
            print(f"round {r + 1}/{rounds} {name}: script {res[name]['script_bench'][-1]['ops']:.0f} ops/s | "
                  + " | ".join(f"{lab.split(',')[0]}{'P16' if 'pipe' in lab else ''} {res[name][lab][-1]['rps']:.0f}"
                               for lab, _ in RB), flush=True)
    for p in paths.values():
        os.unlink(p)
    summary = {}
    for name, d in res.items():
        s = {"script_bench": {k: median(x[k] for x in d["script_bench"]) for k in ("ops", "avg_ms", "p95_ms")}}
        for lab, _ in RB:
            s[lab] = {k: median(x[k] for x in d[lab]) for k in ("rps", "avg_ms", "p50_ms", "p99_ms", "server_cpu_s")}
            s[lab]["ops_per_server_cpu_s"] = median(x["ops_per_server_cpu_s"] for x in d[lab])
            s[lab]["rps_min"], s[lab]["rps_max"] = min(x["rps"] for x in d[lab]), max(x["rps"] for x in d[lab])
        sb = [x["ops"] for x in d["script_bench"]]
        s["script_bench"]["ops_min"], s["script_bench"]["ops_max"] = min(sb), max(sb)
        summary[name] = s
    load = subprocess.run(["uptime"], capture_output=True, text=True).stdout.strip().split("load")[-1]
    meta = {"rounds": rounds, "minutes": round((time.time() - t0) / 60, 1), "load_after": "load" + load,
            "redis_benchmark": subprocess.run(["redis-benchmark", "--version"], capture_output=True,
                                              text=True).stdout.strip(),
            "python": sys.version.split()[0], "rb_runs": {lab: args for lab, args in RB}}
    for d in res.values():
        for x in d["script_bench"]:
            x.pop("raw")
    json.dump({"meta": meta, "summary": summary, "runs": res}, open(out_path, "w"), indent=1)
    print(json.dumps(meta))
    print(f"\n{'server':36}{'script bench':>14}{'SET':>10}{'GET':>10}{'SET P16':>11}{'GET P16':>11}")
    for name, s in summary.items():
        print(f"{name:36}{s['script_bench']['ops']:>14,.0f}" + "".join(
            f"{s[lab]['rps']:>{10 if 'pipe' not in lab else 11},.0f}" for lab, _ in RB))
    print("\nserver CPU-seconds per run (median):")
    for name, s in summary.items():
        print(f"{name:36}" + "".join(f"{s[lab]['server_cpu_s']:>10.2f}" for lab, _ in RB))


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 5)
