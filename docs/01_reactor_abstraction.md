# Reactor abstraction

This mini Reactor splits the old single-file epoll server into small ownership boundaries.

`EventLoop` owns epoll and dispatches active `Channel`s. It does not know whether an fd is a listen socket or a client socket.

`Channel` is the event adapter for one fd. It stores interested events and callbacks.

`Acceptor` owns the listen fd. It handles `accept4()` and hands new connection fds to `TcpServer`.

`TcpConnection` owns one connected fd. It handles read, write, close, partial write, and buffers.

`TcpServer` owns all connections and global policy: max connections, per-IP limits, global pending bytes, timeout scans, and delayed release.

The core dependency direction is:

```text
EventLoop <- Channel <- Acceptor
EventLoop <- Channel <- TcpConnection <- TcpServer
```

Business code enters through callbacks, mainly `messageCallback`.
