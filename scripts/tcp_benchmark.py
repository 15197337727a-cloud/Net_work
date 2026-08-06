#!/usr/bin/env python3

import argparse
import socket
import statistics
import threading
import time


def worker(host, port, requests, payload, results, index):
    latencies = []
    with socket.create_connection((host, port), timeout=5) as sock:
        sock.settimeout(5)
        for _ in range(requests):
            start = time.perf_counter()
            sock.sendall(payload)
            received = bytearray()
            while len(received) < len(payload):
                chunk = sock.recv(len(payload) - len(received))
                if not chunk:
                    raise RuntimeError("connection closed before full echo")
                received.extend(chunk)
            if bytes(received) != payload:
                raise RuntimeError("echo payload mismatch")
            latencies.append((time.perf_counter() - start) * 1000)
    results[index] = latencies


def main():
    parser = argparse.ArgumentParser(description="simple TCP echo benchmark")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9090)
    parser.add_argument("--clients", type=int, default=50)
    parser.add_argument("--requests", type=int, default=100)
    parser.add_argument("--bytes", type=int, default=128)
    args = parser.parse_args()

    payload = (b"x" * max(0, args.bytes - 1)) + b"\n"
    results = [None] * args.clients
    threads = []

    start = time.perf_counter()
    for index in range(args.clients):
        thread = threading.Thread(
            target=worker,
            args=(args.host, args.port, args.requests, payload, results, index),
        )
        thread.start()
        threads.append(thread)

    for thread in threads:
        thread.join()

    elapsed = time.perf_counter() - start
    latencies = [value for item in results if item for value in item]
    total = len(latencies)
    qps = total / elapsed if elapsed > 0 else 0

    print(f"requests={total} elapsed={elapsed:.3f}s qps={qps:.1f}")
    if latencies:
        print(f"latency_ms avg={statistics.mean(latencies):.3f} p50={statistics.median(latencies):.3f} max={max(latencies):.3f}")


if __name__ == "__main__":
    main()
