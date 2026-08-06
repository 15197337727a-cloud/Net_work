#include "TcpConnection.h"

#include "EventLoop.h"
#include "Metrics.h"
#include "ScopedTimer.h"
#include "SocketUtil.h"

#include <cerrno>
#include <cstring>
#include <iostream>
#include <sys/socket.h>
#include <unistd.h>

namespace mini {

namespace {

using observability::Counter;
using observability::Gauge;
using observability::Histogram;
using observability::MetricsRegistry;
using observability::ScopedTimer;

Counter& connectionsTotal() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_connections_total");
    return metric;
}

Counter& connectionsClosed() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_connections_closed_total");
    return metric;
}

Counter& readEvents() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_read_events_total");
    return metric;
}

Counter& writeEvents() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_write_events_total");
    return metric;
}

Counter& bytesRead() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_bytes_read_total");
    return metric;
}

Counter& bytesWritten() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_bytes_written_total");
    return metric;
}

Counter& readAgainQueued() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_read_again_queued_total");
    return metric;
}

Counter& writeAgainQueued() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_write_again_queued_total");
    return metric;
}

Counter& requestBodyLimitExceeded() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_request_body_limit_exceeded_total");
    return metric;
}

Counter& outputBufferLimitExceeded() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_output_buffer_limit_exceeded_total");
    return metric;
}

Counter& globalPendingLimitExceeded() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_global_pending_bytes_limit_exceeded_total");
    return metric;
}

Counter& readErrors() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_read_errors_total");
    return metric;
}

Counter& writeErrors() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_write_errors_total");
    return metric;
}

Counter& appendErrors() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_output_append_errors_total");
    return metric;
}

Counter& sendCalls() {
    static Counter& metric = MetricsRegistry::instance().counter("tcp_send_calls_total");
    return metric;
}

Gauge& activeConnections() {
    static Gauge& metric = MetricsRegistry::instance().gauge("tcp_active_connections");
    return metric;
}

Gauge& outputPendingBytes() {
    static Gauge& metric = MetricsRegistry::instance().gauge("tcp_output_pending_bytes");
    return metric;
}

Histogram& readCallbackMs() {
    static Histogram& metric = MetricsRegistry::instance().histogram("tcp_read_callback_duration_ms");
    return metric;
}

Histogram& writeCallbackMs() {
    static Histogram& metric = MetricsRegistry::instance().histogram("tcp_write_callback_duration_ms");
    return metric;
}

Histogram& messageCallbackMs() {
    static Histogram& metric = MetricsRegistry::instance().histogram("tcp_message_callback_duration_ms");
    return metric;
}

Histogram& readBytesPerEvent() {
    static Histogram& metric = MetricsRegistry::instance().histogram(
        "tcp_read_bytes_per_event",
        observability::defaultSizeBucketsBytes()
    );
    return metric;
}

Histogram& writeBytesPerEvent() {
    static Histogram& metric = MetricsRegistry::instance().histogram(
        "tcp_write_bytes_per_event",
        observability::defaultSizeBucketsBytes()
    );
    return metric;
}

Histogram& sendBytes() {
    static Histogram& metric = MetricsRegistry::instance().histogram(
        "tcp_send_bytes",
        observability::defaultSizeBucketsBytes()
    );
    return metric;
}

} // namespace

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
    connectionsTotal().increment();
    activeConnections().increment();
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
    auto self = shared_from_this();
    loop_->runInLoop([self, data] {
        self->sendInLoop(data);
    });
}

void TcpConnection::shutdown() {
    auto self = shared_from_this();
    loop_->runInLoop([self] {
        if (self->state_ == State::Connected) {
            self->state_ = State::Disconnecting;
            self->shutdownInLoop();
        }
    });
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
    ScopedTimer callback_timer(readCallbackMs());
    readEvents().increment();

    if (state_ == State::Disconnected) {
        return;
    }

    std::size_t event_bytes = 0;
    std::size_t budget = options_.read_budget_bytes;
    while (budget > 0) {
        int saved_errno = 0;
        ssize_t n = input_buffer_.readFd(fd_, &saved_errno, budget);
        if (n > 0) {
            const std::size_t bytes = static_cast<std::size_t>(n);
            event_bytes += bytes;
            budget -= bytes;
            last_active_ = std::chrono::steady_clock::now();
            bytesRead().increment(bytes);

            if (!updateRequestBodyLimit(bytes)) {
                handleClose();
                return;
            }

            if (message_callback_) {
                ScopedTimer message_timer(messageCallbackMs());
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

        if (saved_errno == EMSGSIZE) {
            requestBodyLimitExceeded().increment();
        } else {
            readErrors().increment();
            std::cerr << name_ << " read failed: " << std::strerror(saved_errno) << '\n';
        }
        handleClose();
        return;
    }

    readBytesPerEvent().observe(static_cast<double>(event_bytes));

    if (budget == 0) {
        queueReadAgain();
    }
}

void TcpConnection::handleWrite() {
    ScopedTimer callback_timer(writeCallbackMs());
    writeEvents().increment();

    if (state_ == State::Disconnected || output_buffer_.readableBytes() == 0) {
        return;
    }

    std::size_t event_bytes = 0;
    std::size_t budget = options_.write_budget_bytes;
    while (budget > 0 && output_buffer_.readableBytes() > 0) {
        const std::size_t before = output_buffer_.readableBytes();
        int saved_errno = 0;
        ssize_t n = output_buffer_.writeFd(fd_, &saved_errno, budget);

        if (n > 0) {
            const std::size_t bytes = static_cast<std::size_t>(n);
            event_bytes += bytes;
            budget -= bytes;
            last_active_ = std::chrono::steady_clock::now();
            bytesWritten().increment(bytes);
            outputPendingBytes().decrement(static_cast<double>(bytes));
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

        writeErrors().increment();
        std::cerr << name_ << " write failed: " << std::strerror(saved_errno) << '\n';
        handleClose();
        return;
    }

    writeBytesPerEvent().observe(static_cast<double>(event_bytes));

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

    const std::size_t pending = output_buffer_.readableBytes();
    if (pending > 0) {
        outputPendingBytes().decrement(static_cast<double>(pending));
    }
    has_output_pending_since_ = false;

    connectionsClosed().increment();
    activeConnections().decrement();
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
    sendCalls().increment();
    sendBytes().observe(static_cast<double>(data.size()));

    if (state_ == State::Disconnected || data.empty()) {
        return;
    }

    if (!output_buffer_.canAppend(data.size())) {
        outputBufferLimitExceeded().increment();
        std::cerr << name_ << " output buffer limit exceeded\n";
        handleClose();
        return;
    }

    bool reserved_global_pending = false;
    if (output_append_permit_callback_) {
        if (!output_append_permit_callback_(data.size())) {
            globalPendingLimitExceeded().increment();
            std::cerr << name_ << " global pending bytes limit exceeded\n";
            handleClose();
            return;
        }
        reserved_global_pending = true;
    }

    const bool was_empty = output_buffer_.readableBytes() == 0;
    try {
        output_buffer_.append(data);
    } catch (const std::exception& ex) {
        appendErrors().increment();
        if (reserved_global_pending && output_bytes_removed_callback_) {
            output_bytes_removed_callback_(data.size());
        }
        std::cerr << name_ << " output append failed: " << ex.what() << '\n';
        handleClose();
        return;
    }

    outputPendingBytes().increment(static_cast<double>(data.size()));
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
    readAgainQueued().increment();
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
    writeAgainQueued().increment();
    auto self = shared_from_this();
    loop_->queueInLoop([self] {
        self->write_again_queued_ = false;
        self->handleWrite();
    });
}

bool TcpConnection::updateRequestBodyLimit(std::size_t bytes) {
    if (request_body_bytes_ > options_.max_request_body_bytes ||
        bytes > options_.max_request_body_bytes - request_body_bytes_) {
        requestBodyLimitExceeded().increment();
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
