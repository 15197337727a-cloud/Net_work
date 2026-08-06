# Day03 review

Checklist for this mini Reactor:

- non-blocking listen and connection sockets
- epoll ET mode
- `EINTR` handling
- `EAGAIN` handling
- partial write through output buffer
- per-event read/write budget
- application continuation through `queueInLoop()`
- max connection count
- per-IP connection count
- per-connection output buffer limit
- global pending bytes limit
- request body limit
- idle timeout
- slow client close
- EMFILE/ENFILE reserve-fd strategy
- delayed connection release
- signal-triggered shutdown

Known simplifications:

- logging is still synchronous `stderr` in several places
- timers are simple vector scans
- protocol parsing is line/body-size oriented, not HTTP
- there is one loop thread and no thread pool
- graceful shutdown is intentionally minimal
