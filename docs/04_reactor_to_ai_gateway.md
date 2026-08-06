# Reactor to AI gateway

The mini Reactor is suitable as the network layer for an AI gateway, but inference must not execute inside `EventLoop`.

Recommended shape:

```text
TcpConnection read
  -> parse bounded request
  -> validate body size
  -> enqueue inference task
  -> return to EventLoop

worker / inference service completes
  -> EventLoop::queueInLoop()
  -> conn->send(response)
```

Gateway additions:

- HTTP or framed binary protocol parser
- request queue limit
- inference timeout and cancellation
- client disconnect cancellation
- streaming response support
- authentication outside the hot event path
- metrics for queue depth, model latency, and network backpressure

Keep the loop responsible for IO readiness only. Model work belongs in a worker pool or remote inference service.
