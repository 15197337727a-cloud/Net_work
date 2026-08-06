#pragma once

#include "Acceptor.h"
#include "Buffer.h"
#include "TcpConnection.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace mini {

class EventLoop;

struct TcpServerOptions {
    std::size_t max_connections = 10000;
    std::size_t max_connections_per_ip = 512;
    std::size_t max_global_pending_bytes = 256 * 1024 * 1024;
    TcpConnectionOptions connection;
    std::chrono::seconds idle_timeout = std::chrono::seconds(120);
    std::chrono::seconds slow_client_timeout = std::chrono::seconds(30);
};

class TcpServer {
public:
    using MessageCallback = TcpConnection::MessageCallback;
    using ConnectionCallback = TcpConnection::ConnectionCallback;

    TcpServer(EventLoop* loop, std::uint16_t port, TcpServerOptions options = {});
    ~TcpServer();

    TcpServer(const TcpServer&) = delete;
    TcpServer& operator=(const TcpServer&) = delete;

    void setMessageCallback(MessageCallback cb);
    void setConnectionCallback(ConnectionCallback cb);

    void start();
    void stop();

private:
    void newConnection(int fd, const sockaddr_in& peer_addr);
    void removeConnection(const TcpConnection::Ptr& conn);
    bool reserveGlobalPendingBytes(std::size_t bytes);
    void releaseGlobalPendingBytes(std::size_t bytes);
    void reapTimeouts();
    void decrementPeerIp(std::uint32_t ip);

    EventLoop* loop_;
    TcpServerOptions options_;
    std::unique_ptr<Acceptor> acceptor_;
    std::unordered_map<std::string, TcpConnection::Ptr> connections_;
    std::unordered_map<std::uint32_t, std::size_t> per_ip_connections_;
    std::vector<TcpConnection::Ptr> retired_connections_;

    std::uint32_t next_generation_ = 1;
    std::uint64_t next_connection_id_ = 1;
    std::size_t global_pending_bytes_ = 0;
    bool started_ = false;

    MessageCallback message_callback_;
    ConnectionCallback connection_callback_;
};

} // namespace mini
