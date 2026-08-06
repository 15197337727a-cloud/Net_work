# day03 mini reactor

Linux-only C++17 mini Reactor echo server.

## Structure

```text
networkEnter/
  CMakeLists.txt
  src/
    main.cpp
    EventLoop.h/.cpp
    Channel.h/.cpp
    Acceptor.h/.cpp
    TcpConnection.h/.cpp
    TcpServer.h/.cpp
    Buffer.h/.cpp
    SocketUtil.h
  scripts/
    tcp_benchmark.py
  docs/
    01_reactor_abstraction.md
    02_eventloop_invariants.md
    03_connection_lifecycle.md
    04_reactor_to_ai_gateway.md
    05_day03_review.md
```

## Build

```sh
cmake -S . -B build
cmake --build build
```

## Run

```sh
./build/mini_reactor_echo 9090
```

## Test

```sh
nc 127.0.0.1 9090
```

or:

```sh
python3 scripts/tcp_benchmark.py --host 127.0.0.1 --port 9090 --clients 100 --requests 100
```

## Reactor Boundaries

- `EventLoop`: owns epoll, dispatches active `Channel`s, runs pending functors and timers.
- `Channel`: represents one fd's interested events and callbacks.
- `Acceptor`: owns listen fd and accepts new connections.
- `TcpConnection`: owns one connected fd, input/output buffers, partial write state, and connection lifecycle.
- `TcpServer`: owns `Acceptor`, all `TcpConnection`s, global limits, per-IP limits, and timeout scans.
- `Buffer`: byte storage with reader/writer indexes.

The event loop must not execute AI inference. Inference work should be queued to an external executor or service, then responses should be returned to the loop through `queueInLoop()`.
