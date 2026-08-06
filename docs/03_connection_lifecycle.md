# Connection lifecycle

New connection flow:

```text
listen fd readable
  -> Acceptor::handleRead()
  -> accept4()
  -> TcpServer::newConnection()
  -> create TcpConnection
  -> TcpConnection::connectEstablished()
  -> conn Channel enableReading()
```

Read flow:

```text
conn fd readable
  -> TcpConnection::handleRead()
  -> input Buffer::readFd()
  -> messageCallback(conn, input)
```

Write flow:

```text
conn->send(data)
  -> append to output Buffer
  -> enable EPOLLOUT
  -> TcpConnection::handleWrite()
  -> Buffer::writeFd()
  -> disable EPOLLOUT when output buffer is empty
```

Close flow:

```text
read == 0 / EPOLLHUP / EPOLLERR
  -> TcpConnection::handleClose()
  -> TcpServer::removeConnection()
  -> Channel removed from epoll
  -> fd closed
  -> shared_ptr delayed release
```

Delayed release keeps the connection object alive until the current event batch and queued callbacks finish.
