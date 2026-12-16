import socket
import time
import statistics
import argparse

HOST = "127.0.0.1"
PORT = 6380

def encode(*parts):
    values = [str(part).encode() for part in parts]
    message = f"*{len(values)}\r\n".encode()
    for value in values:
        message += f"${len(value)}\r\n".encode()
        message += value + b"\r\n"
    return message

def read_simple_or_error(reader):
    line = reader.readline()
    if not line:
        raise ConnectionError("server closed connection")
    if line.startswith(b"-"):
        raise RuntimeError(line.decode(errors="replace").strip())
    return line

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--operations", type=int, default=10000)
    args = parser.parse_args()

    latencies = []

    with socket.create_connection((HOST, PORT)) as sock:
        reader = sock.makefile("rb")

        started = time.perf_counter()

        for index in range(args.operations):
            key = f"bench:{index}"
            payload = encode("SET", key, f"value-{index}")

            operation_started = time.perf_counter()
            sock.sendall(payload)
            read_simple_or_error(reader)
            latencies.append(
                (time.perf_counter() - operation_started) * 1000
            )

        elapsed = time.perf_counter() - started

    latencies.sort()
    p95_index = min(len(latencies) - 1, int(len(latencies) * 0.95))

    print(f"Operations: {args.operations}")
    print(f"Elapsed seconds: {elapsed:.4f}")
    print(f"Throughput: {args.operations / elapsed:.2f} ops/sec")
    print(f"Average latency: {statistics.mean(latencies):.4f} ms")
    print(f"P95 latency: {latencies[p95_index]:.4f} ms")

if __name__ == "__main__":
    main()
