# EventLoop invariants

`EventLoop` is a single-thread owner of epoll state.

Important invariants:

- `updateChannel()` and `removeChannel()` run in the loop thread.
- fd callbacks must be short and bounded.
- blocking work must not run inside the loop.
- `queueInLoop()` is the safe cross-thread entry point.
- timers run in the loop and must also stay bounded.
- `epoll_wait()` handles `EINTR`.
- `eventfd` is used to wake the loop when new functors are queued.

The loop can do:

- event polling
- active channel dispatch
- pending functor execution
- timer callback execution

The loop must not do:

- model inference
- database calls
- synchronous disk logging
- long JSON parsing
- file IO
- blocking RPC calls
- unbounded CPU work
