#pragma once

#include <cstdint>
#include <functional>

namespace mini {

class EventLoop;

class Channel {
public:
    using EventCallback = std::function<void()>;

    Channel(EventLoop* loop, int fd);
    ~Channel();

    Channel(const Channel&) = delete;
    Channel& operator=(const Channel&) = delete;

    void handleEvent();

    void setReadCallback(EventCallback cb);
    void setWriteCallback(EventCallback cb);
    void setCloseCallback(EventCallback cb);
    void setErrorCallback(EventCallback cb);

    void enableReading();
    void enableWriting();
    void disableWriting();
    void disableAll();
    void remove();

    int fd() const;
    std::uint32_t events() const;
    void setRevents(std::uint32_t revents);
    bool isNoneEvent() const;
    bool isWriting() const;
    bool isInEpoll() const;
    void setInEpoll(bool in_epoll);

private:
    void update();

    EventLoop* loop_;
    const int fd_;
    std::uint32_t events_ = 0;
    std::uint32_t revents_ = 0;
    bool in_epoll_ = false;

    EventCallback read_callback_;
    EventCallback write_callback_;
    EventCallback close_callback_;
    EventCallback error_callback_;
};

} // namespace mini
