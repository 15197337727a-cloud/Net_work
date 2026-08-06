#include "TcpConnection.h"

#include "EventLoop.h"
#include "SocketUtil.h"

#include <cerrno>
#include <cstring>
#include <iostream>
#include <sys/socket.h>
#include <unistd.h>

namespace mini {

TcpConnection::TcpConnection(
    EventLoop* loop,
    std::string name,
    int fd,
    const sockaddr_in& peer_addr,
    std::uint32_t generation,
    TcpConnectionOptions options
)
    : loop_(loop),
      name_(std::move(name)),
      fd_(fd),
      peer_addr_(peer_addr),
      generation_(generation),
      channel_(std::make_unique<Channel>(loop, fd)),
      options_(options),
      input_buffer_(options.max_request_body_bytes),
      output_buffer_(options.max_output_buffer_bytes),
      last_active_(std::chrono::steady_clock::now()),
      output_pending_since_(last_active_) {
    channel_->setReadCallback([this] {
        handleRead();
    });
    channel_->setWriteCallback([this] {
        handleWrite();
    });
    channel_->setCloseCallback([this] {
        handleClose();
    });
    channel_->setErrorCallback([this] {
        handleError();
    });
}

TcpConnection::~TcpConnection() {
    closeFd();
}

void TcpConnection::connectEstablished() {
    loop_->assertInLoopThread();
    state_ = State::Connected;
    channel_->enableReading();
    if (connection_callback_) {
        connection_callback_(shared_from_this());
    }
}

void TcpConnection::connectDestroyed() {
    loop_->assertInLoopThread();
    if (state_ == State::Connected || state_ == State::Disconnecting) {
        state_ = State::Disconnected;
        channel_->disableAll();
    }
    channel_->remove();
    closeFd();
}

void TcpConnection::send(const std::string& data) {
    if (state_ != State::Connected && state_ != State::Disconnecting) {
        return;
    }

    auto self = shared_from_this();
    loop_->runInLoop([self, data] {
        self->sendInLoop(data);
    });
}

void TcpConnection::shutdown() {
    if (state_ == State::Connected) {
        state_ = State::Disconnecting;
        auto self = shared_from_this();
        loop_->runInLoop([self] {
            self->shutdownInLoop();
        });
    }
}

void TcpConnection::forceClose() {
    auto self = shared_from_this();
    loop_->queueInLoop([self] {
        self->handleClose();
    });
}

void TcpConnection::setConnectionCallback(ConnectionCallback cb) {
    connection_callback_ = std::move(cb);
}

void TcpConnection::setMessageCallback(MessageCallback cb) {
    message_callback_ = std::move(cb);
}

void TcpConnection::setCloseCallback(CloseCallback cb) {
    close_callback_ = std::move(cb);
}

void TcpConnection::setWriteCompleteCallback(WriteCompleteCallback cb) {
    write_complete_callback_ = std::move(cb);
}

void TcpConnection::setOutputAppendPermitCallback(OutputAppendPermitCallback cb) {
    output_append_permit_callback_ = std::move(cb);
}

void TcpConnection::setOutputBytesRemovedCallback(OutputBytesRemovedCallback cb) {
    output_bytes_removed_callback_ = std::move(cb);
}

const std::string& TcpConnection::name() const {
    return name_;
}

int TcpConnection::fd() const {
    return fd_;
}

std::uint32_t TcpConnection::generation() const {
    return generation_;
}

std::uint32_t TcpConnection::peerIp() const {
    return peer_addr_.sin_addr.s_addr;
}

std::size_t TcpConnection::pendingBytes() const {
    return output_buffer_.readableBytes();
}

std::chrono::steady_clock::time_point TcpConnection::lastActive() const {
    return last_active_;
}

std::chrono::steady_clock::time_point TcpConnection::outputPendingSince() const {
    return output_pending_since_;
}

bool TcpConnection::hasOutputPending() const {
    return has_output_pending_since_;
}

void TcpConnection::handleRead() {
    if (state_ == State::Disconnected) {
        return;
    }

    std::size_t budget = options_.read_budget_bytes;
    while (budget > 0) {
        int saved_errno = 0;
        ssize_t n = input_buffer_.readFd(fd_, &saved_errno, budget);
        if (n > 0) {
            const std::size_t bytes = static_cast<std::size_t>(n);
            budget -= bytes;
            last_active_ = std::chrono::steady_clock::now();

            if (!updateRequestBodyLimit(bytes)) {
                handleClose();
                return;
            }

            if (message_callback_) {
                message_callback_(shared_from_this(), &input_buffer_);
            }

            if (state_ == State::Disconnected) {
                return;
            }
            continue;
        }

        if (n == 0) {
            handleClose();
            return;
        }

        if (saved_errno == EINTR) {
            continue;
        }

        if (isWouldBlock(saved_errno)) {
            break;
        }

        std::cerr << name_ << " read failed: " << std::strerror(saved_errno) << '\n';
        handleClose();
        return;
    }

    if (budget == 0) {
        queueReadAgain();
    }
}

void TcpConnection::handleWrite() {
    if (state_ == State::Disconnected || output_buffer_.readableBytes() == 0) {
        return;
    }

    std::size_t budget = options_.write_budget_bytes;
    while (budget > 0 && output_buffer_.readableBytes() > 0) {
        const std::size_t before = output_buffer_.readableBytes();
        int saved_errno = 0;
        ssize_t n = output_buffer_.writeFd(fd_, &saved_errno, budget);

        if (n > 0) {
            const std::size_t bytes = static_cast<std::size_t>(n);
            budget -= bytes;
            last_active_ = std::chrono::steady_clock::now();
            if (output_bytes_removed_callback_) {
                output_bytes_removed_callback_(bytes);
            }
            if (before == output_buffer_.readableBytes()) {
                break;
            }
            continue;
        }

        if (n == 0) {
            break;
        }

        if (saved_errno == EINTR) {
            continue;
        }

        if (isWouldBlock(saved_errno)) {
            break;
        }

        std::cerr << name_ << " write failed: " << std::strerror(saved_errno) << '\n';
        handleClose();
        return;
    }

    if (output_buffer_.readableBytes() == 0) {
        has_output_pending_since_ = false;
        if (channel_->isWriting()) {
            channel_->disableWriting();
        }
        if (write_complete_callback_) {
            write_complete_callback_(shared_from_this());
        }
        if (state_ == State::Disconnecting) {
            shutdownInLoop();
        }
        return;
    }

    if (budget == 0) {
        queueWriteAgain();
    }
}

void TcpConnection::handleClose() {
    if (state_ == State::Disconnected) {
        return;
    }

    state_ = State::Disconnected;
    channel_->disableAll();
    if (close_callback_) {
        close_callback_(shared_from_this());
    }
}

void TcpConnection::handleError() {
    int err = 0;
    socklen_t len = sizeof(err);
    if (::getsockopt(fd_, SOL_SOCKET, SO_ERROR, &err, &len) == -1) {
        err = errno;
    }
    std::cerr << name_ << " socket error: " << std::strerror(err) << '\n';
    handleClose();
}

void TcpConnection::sendInLoop(std::string data) {
    if (state_ == State::Disconnected || data.empty()) {
        return;
    }

    if (!output_buffer_.canAppend(data.size())) {
        std::cerr << name_ << " output buffer limit exceeded\n";
        handleClose();
        return;
    }

    if (output_append_permit_callback_ && !output_append_permit_callback_(data.size())) {
        std::cerr << name_ << " global pending bytes limit exceeded\n";
        handleClose();
        return;
    }

    const bool was_empty = output_buffer_.readableBytes() == 0;
    output_buffer_.append(data);
    if (was_empty) {
        has_output_pending_since_ = true;
        output_pending_since_ = std::chrono::steady_clock::now();
    }

    if (!channel_->isWriting()) {
        channel_->enableWriting();
    }
    queueWriteAgain();
}

void TcpConnection::shutdownInLoop() {
    if (!channel_->isWriting() && output_buffer_.readableBytes() == 0 && fd_ != -1) {
        ::shutdown(fd_, SHUT_WR);
    }
}

void TcpConnection::closeFd() {
    if (fd_ != -1) {
        ::close(fd_);
        fd_ = -1;
    }
}

void TcpConnection::queueReadAgain() {
    if (read_again_queued_ || state_ == State::Disconnected) {
        return;
    }
    read_again_queued_ = true;
    auto self = shared_from_this();
    loop_->queueInLoop([self] {
        self->read_again_queued_ = false;
        self->handleRead();
    });
}

void TcpConnection::queueWriteAgain() {
    if (write_again_queued_ || state_ == State::Disconnected) {
        return;
    }
    write_again_queued_ = true;
    auto self = shared_from_this();
    loop_->queueInLoop([self] {
        self->write_again_queued_ = false;
        self->handleWrite();
    });
}

bool TcpConnection::updateRequestBodyLimit(std::size_t bytes) {
    if (request_body_bytes_ > options_.max_request_body_bytes ||
        bytes > options_.max_request_body_bytes - request_body_bytes_) {
        std::cerr << name_ << " request body limit exceeded\n";
        return false;
    }

    request_body_bytes_ += bytes;
    if (input_buffer_.findChar('\n')) {
        request_body_bytes_ = 0;
    }
    return true;
}

} // namespace mini
