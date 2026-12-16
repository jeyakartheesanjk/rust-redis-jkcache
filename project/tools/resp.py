"""MINE: shared helpers for the JKCache tests (not part of the script).

- encode(): RESP array of bulk strings, the same framing as the script's client.py
- read_reply(): reads ONE reply and returns it raw (bytes), so tests can show exactly what came back
- Server: starts a server binary on loopback, waits for the port, measures RSS, stops only that PID
"""
import os
import tempfile
import resource
import socket
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
V1_DEBUG = ROOT / "jkcache/target/debug/jkcache"
V1_RELEASE = ROOT / "jkcache/target/release/jkcache"
V2_RELEASE = ROOT / "jkcache-v2/target/release/jkcache-v2"
REDIS = "/opt/homebrew/bin/redis-server"
HOST = "127.0.0.1"
V1_PORT = 6380          # hard-coded in the script's main.rs
V2_PORT = 6381
REDIS_PORT = 6390       # my own throwaway Redis; the user's Redis on 6379 is never touched


def encode(*parts):
    vals = [p if isinstance(p, bytes) else str(p).encode() for p in parts]
    out = f"*{len(vals)}\r\n".encode()
    for v in vals:
        out += f"${len(v)}\r\n".encode() + v + b"\r\n"
    return out


def read_reply(f):
    line = f.readline()
    if not line:
        return None  # connection closed
    if line[:1] == b"$" and line[1:-2] != b"-1":
        n = int(line[1:-2])
        return line + f.read(n + 2)
    if line[:1] == b"*":
        out = line
        for _ in range(int(line[1:-2])):
            out += read_reply(f) or b""
        return out
    return line


def connect(port, timeout=5.0):
    s = socket.create_connection((HOST, port), timeout=timeout)
    return s, s.makefile("rb")


def port_open(port):
    try:
        socket.create_connection((HOST, port), timeout=0.2).close()
        return True
    except OSError:
        return False


def rss_mb(pid):
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    return int(out) / 1024 if out else None


class Server:
    """Starts one server process. nofile sets RLIMIT_NOFILE for that process only."""

    def __init__(self, cmd, port, log=None, nofile=None, env=None):
        self.cmd, self.port, self.log, self.nofile = [str(c) for c in cmd], port, log, nofile
        self.env = {**os.environ, **(env or {})}

    def _limits(self):
        if self.nofile:
            resource.setrlimit(resource.RLIMIT_NOFILE, (self.nofile, self.nofile))

    def __enter__(self):
        assert not port_open(self.port), f"port {self.port} already in use"
        self.logf = open(self.log, "wb") if self.log else subprocess.DEVNULL
        self.p = subprocess.Popen(self.cmd, stdout=self.logf, stderr=subprocess.STDOUT, preexec_fn=self._limits,
                                  env=self.env)
        for _ in range(200):
            if port_open(self.port):
                break
            time.sleep(0.05)
        else:
            raise RuntimeError(f"{self.cmd[0]} did not open port {self.port}")
        return self

    @property
    def pid(self):
        return self.p.pid

    def alive(self):
        return self.p.poll() is None

    def __exit__(self, *a):
        if self.p.poll() is None:
            self.p.terminate()
            try:
                self.p.wait(5)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait()
        if self.log:
            self.logf.close()


def redis_cmd(port=REDIS_PORT):
    # no persistence, no files: a fair in-memory comparison and nothing written to disk
    return [REDIS, "--port", str(port), "--bind", HOST, "--save", "", "--appendonly", "no", "--protected-mode", "yes",
            "--dir", tempfile.gettempdir()]


def clean(text):
    """Strip personal paths from recorded output."""
    home = str(Path.home())
    return text.replace(str(ROOT) + "/", "project/").replace(home, "~")
