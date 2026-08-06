#pragma once

#include "Channel.h"

#include <cstdint>
#include <functional>
#include <netinet/in.h>

namespace mini {

class EventLoop;

class Acceptor {
public:
    using NewConnectionCallback = std::function<void(int, const sockaddr_in&)>;

    Acceptor(EventLoop* loop, std::uint16_t port);
    ~Acceptor();

    Acceptor(const Acceptor&) = delete;
    Acceptor& operator=(const Acceptor&) = delete;

    void setNewConnectionCallback(NewConnectionCallback cb);
    void listen();
    void stop();

private:
    void handleRead();
    void handleFdExhaustion();

    EventLoop* loop_;
    int listen_fd_ = -1;
    int reserve_fd_ = -1;
    Channel accept_channel_;
    NewConnectionCallback new_connection_callback_;
    bool listening_ = false;
};

} // namespace mini
