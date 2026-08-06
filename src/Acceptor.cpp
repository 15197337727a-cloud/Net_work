#include "Acceptor.h"

#include "EventLoop.h"
#include "SocketUtil.h"

#include <chrono>
#include <fcntl.h>
#include <iostream>
#include <sys/socket.h>
#include <unistd.h>

namespace mini {

namespace {

constexpr int kBacklog = 1024;
constexpr std::size_t kAcceptBudget = 64;

} // namespace

Acceptor::Acceptor(EventLoop* loop, std::uint16_t port)
    : loop_(loop),
      listen_fd_(createListenSocket(port, kBacklog)),
      reserve_fd_(::open("/dev/null", O_RDONLY | O_CLOEXEC)),
      accept_channel_(loop, listen_fd_) {
    accept_channel_.setReadCallback([this] {
        handleRead();
    });
}

Acceptor::~Acceptor() {
    stop();
    if (reserve_fd_ != -1) {
        ::close(reserve_fd_);
    }
}

void Acceptor::setNewConnectionCallback(NewConnectionCallback cb) {
    new_connection_callback_ = std::move(cb);
}

void Acceptor::listen() {
    loop_->assertInLoopThread();
    listening_ = true;
    accept_channel_.enableReading();
}

void Acceptor::stop() {
    if (!listening_) {
        return;
    }

    listening_ = false;
    accept_channel_.disableAll();
    accept_channel_.remove();

    if (listen_fd_ != -1) {
        ::close(listen_fd_);
        listen_fd_ = -1;
    }
}

void Acceptor::handleRead() {
    std::size_t accepted = 0;

    while (accepted < kAcceptBudget) {
        sockaddr_in peer_addr {};
        socklen_t len = sizeof(peer_addr);
        int conn_fd = ::accept4(
            listen_fd_,
            reinterpret_cast<sockaddr*>(&peer_addr),
            &len,
            SOCK_NONBLOCK | SOCK_CLOEXEC
        );

        if (conn_fd == -1) {
            if (errno == EINTR) {
                continue;
            }
            if (isWouldBlock(errno)) {
                return;
            }
            if (errno == EMFILE || errno == ENFILE) {
                handleFdExhaustion();
                return;
            }

            std::cerr << "accept failed: " << std::strerror(errno) << '\n';
            return;
        }

        ++accepted;
        if (new_connection_callback_) {
            new_connection_callback_(conn_fd, peer_addr);
        } else {
            ::close(conn_fd);
        }
    }

    loop_->queueInLoop([this] {
        if (listening_) {
            handleRead();
        }
    });
}

void Acceptor::handleFdExhaustion() {
    std::cerr << "accept failed with EMFILE/ENFILE; pausing accept\n";
    accept_channel_.disableAll();

    if (reserve_fd_ != -1) {
        ::close(reserve_fd_);
        reserve_fd_ = -1;
    }

    int fd = ::accept4(listen_fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
    if (fd != -1) {
        ::close(fd);
    }

    reserve_fd_ = ::open("/dev/null", O_RDONLY | O_CLOEXEC);

    loop_->runAfter(std::chrono::milliseconds(1000), [this] {
        if (listening_) {
            accept_channel_.enableReading();
        }
    });
}

} // namespace mini
