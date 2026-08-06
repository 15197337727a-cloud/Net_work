#pragma once

#include "Buffer.h"
#include "Channel.h"

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <netinet/in.h>
#include <string>

namespace mini {

class EventLoop;

struct TcpConnectionOptions {
    std::size_t max_output_buffer_bytes = 4 * 1024 * 1024;
    std::size_t max_request_body_bytes = 1 * 1024 * 1024;
    std::size_t read_budget_bytes = 64 * 1024;
    std::size_t write_budget_bytes = 64 * 1024;
};

class TcpConnection : public std::enable_shared_from_this<TcpConnection> {
public:
    using Ptr = std::shared_ptr<TcpConnection>;
    using ConnectionCallback = std::function<void(const Ptr&)>;
    using MessageCallback = std::function<void(const Ptr&, Buffer*)>;
    using CloseCallback = std::function<void(const Ptr&)>;
    using WriteCompleteCallback = std::function<void(const Ptr&)>;
    using OutputAppendPermitCallback = std::function<bool(std::size_t)>;
    using OutputBytesRemovedCallback = std::function<void(std::size_t)>;

    TcpConnection(
        EventLoop* loop,
        std::string name,
        int fd,
        const sockaddr_in& peer_addr,
        std::uint32_t generation,
        TcpConnectionOptions options
    );
    ~TcpConnection();

    TcpConnection(const TcpConnection&) = delete;
    TcpConnection& operator=(const TcpConnection&) = delete;

    void connectEstablished();
    void connectDestroyed();

    void send(const std::string& data);
    void shutdown();
    void forceClose();

    void setConnectionCallback(ConnectionCallback cb);
    void setMessageCallback(MessageCallback cb);
    void setCloseCallback(CloseCallback cb);
    void setWriteCompleteCallback(WriteCompleteCallback cb);
    void setOutputAppendPermitCallback(OutputAppendPermitCallback cb);
    void setOutputBytesRemovedCallback(OutputBytesRemovedCallback cb);

    const std::string& name() const;
    int fd() const;
    std::uint32_t generation() const;
    std::uint32_t peerIp() const;
    std::size_t pendingBytes() const;
    std::chrono::steady_clock::time_point lastActive() const;
    std::chrono::steady_clock::time_point outputPendingSince() const;
    bool hasOutputPending() const;

private:
    enum class State {
        Connecting,
        Connected,
        Disconnecting,
        Disconnected
    };

    void handleRead();
    void handleWrite();
    void handleClose();
    void handleError();
    void sendInLoop(std::string data);
    void shutdownInLoop();
    void closeFd();
    void queueReadAgain();
    void queueWriteAgain();
    bool updateRequestBodyLimit(std::size_t bytes);

    EventLoop* loop_;
    const std::string name_;
    int fd_;
    sockaddr_in peer_addr_;
    std::uint32_t generation_;
    std::unique_ptr<Channel> channel_;
    TcpConnectionOptions options_;

    State state_ = State::Connecting;
    Buffer input_buffer_;
    Buffer output_buffer_;
    std::size_t request_body_bytes_ = 0;

    bool read_again_queued_ = false;
    bool write_again_queued_ = false;
    bool has_output_pending_since_ = false;

    std::chrono::steady_clock::time_point last_active_;
    std::chrono::steady_clock::time_point output_pending_since_;

    ConnectionCallback connection_callback_;
    MessageCallback message_callback_;
    CloseCallback close_callback_;
    WriteCompleteCallback write_complete_callback_;
    OutputAppendPermitCallback output_append_permit_callback_;
    OutputBytesRemovedCallback output_bytes_removed_callback_;
};

} // namespace mini
