#include "TcpServer.h"

#include "EventLoop.h"
#include "SocketUtil.h"

#include <chrono>
#include <iostream>
#include <unistd.h>

namespace mini {

TcpServer::TcpServer(EventLoop* loop, std::uint16_t port, TcpServerOptions options)
    : loop_(loop),
      options_(options),
      acceptor_(std::make_unique<Acceptor>(loop, port)) {
    acceptor_->setNewConnectionCallback([this](int fd, const sockaddr_in& peer_addr) {
        newConnection(fd, peer_addr);
    });

    loop_->runEvery(std::chrono::seconds(1), [this] {
        reapTimeouts();
    });
}

TcpServer::~TcpServer() {
    stop();
}

void TcpServer::setMessageCallback(MessageCallback cb) {
    message_callback_ = std::move(cb);
}

void TcpServer::setConnectionCallback(ConnectionCallback cb) {
    connection_callback_ = std::move(cb);
}

void TcpServer::start() {
    if (started_) {
        return;
    }
    started_ = true;
    loop_->runInLoop([this] {
        acceptor_->listen();
    });
}

void TcpServer::stop() {
    if (!started_) {
        return;
    }
    started_ = false;

    loop_->runInLoop([this] {
        acceptor_->stop();
        std::vector<TcpConnection::Ptr> conns;
        conns.reserve(connections_.size());
        for (auto& item : connections_) {
            conns.push_back(item.second);
        }
        for (const auto& conn : conns) {
            conn->forceClose();
        }
    });
}

void TcpServer::newConnection(int fd, const sockaddr_in& peer_addr) {
    if (connections_.size() >= options_.max_connections) {
        std::cerr << "reject " << sockaddrToString(peer_addr) << " reason=max_connections\n";
        ::close(fd);
        return;
    }

    const std::uint32_t ip = ipv4Key(peer_addr);
    if (per_ip_connections_[ip] >= options_.max_connections_per_ip) {
        std::cerr << "reject " << sockaddrToString(peer_addr) << " reason=per_ip_limit\n";
        ::close(fd);
        return;
    }

    const std::string name = "conn-" + std::to_string(next_connection_id_++);
    const std::uint32_t generation = next_generation_++;
    auto conn = std::make_shared<TcpConnection>(
        loop_,
        name,
        fd,
        peer_addr,
        generation,
        options_.connection
    );

    conn->setConnectionCallback(connection_callback_);
    conn->setMessageCallback(message_callback_);
    conn->setCloseCallback([this](const TcpConnection::Ptr& closed) {
        removeConnection(closed);
    });
    conn->setOutputAppendPermitCallback([this](std::size_t bytes) {
        return reserveGlobalPendingBytes(bytes);
    });
    conn->setOutputBytesRemovedCallback([this](std::size_t bytes) {
        releaseGlobalPendingBytes(bytes);
    });

    ++per_ip_connections_[ip];
    connections_[name] = conn;

    std::cerr << "accepted " << name << " peer=" << sockaddrToString(peer_addr)
              << " generation=" << generation << '\n';
    conn->connectEstablished();
}

void TcpServer::removeConnection(const TcpConnection::Ptr& conn) {
    auto it = connections_.find(conn->name());
    if (it == connections_.end()) {
        return;
    }

    releaseGlobalPendingBytes(conn->pendingBytes());
    decrementPeerIp(conn->peerIp());

    TcpConnection::Ptr retired = it->second;
    connections_.erase(it);
    retired->connectDestroyed();

    retired_connections_.push_back(std::move(retired));
    loop_->queueInLoop([this] {
        retired_connections_.clear();
    });
}

bool TcpServer::reserveGlobalPendingBytes(std::size_t bytes) {
    if (global_pending_bytes_ > options_.max_global_pending_bytes ||
        bytes > options_.max_global_pending_bytes - global_pending_bytes_) {
        return false;
    }

    global_pending_bytes_ += bytes;
    return true;
}

void TcpServer::releaseGlobalPendingBytes(std::size_t bytes) {
    if (bytes > global_pending_bytes_) {
        global_pending_bytes_ = 0;
    } else {
        global_pending_bytes_ -= bytes;
    }
}

void TcpServer::reapTimeouts() {
    const auto now = std::chrono::steady_clock::now();
    std::vector<TcpConnection::Ptr> to_close;

    for (const auto& item : connections_) {
        const TcpConnection::Ptr& conn = item.second;
        if (conn->hasOutputPending() &&
            now - conn->outputPendingSince() >= options_.slow_client_timeout) {
            std::cerr << "close " << conn->name() << " reason=slow_client\n";
            to_close.push_back(conn);
            continue;
        }

        if (now - conn->lastActive() >= options_.idle_timeout) {
            std::cerr << "close " << conn->name() << " reason=idle_timeout\n";
            to_close.push_back(conn);
        }
    }

    for (const auto& conn : to_close) {
        conn->forceClose();
    }
}

void TcpServer::decrementPeerIp(std::uint32_t ip) {
    auto it = per_ip_connections_.find(ip);
    if (it == per_ip_connections_.end()) {
        return;
    }

    if (it->second <= 1) {
        per_ip_connections_.erase(it);
    } else {
        --it->second;
    }
}

} // namespace mini
