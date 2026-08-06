#include "Channel.h"

#include "EventLoop.h"

#include <sys/epoll.h>

namespace mini {

namespace {

constexpr std::uint32_t kReadEvent = EPOLLIN | EPOLLPRI | EPOLLRDHUP;
constexpr std::uint32_t kWriteEvent = EPOLLOUT;

} // namespace

Channel::Channel(EventLoop* loop, int fd)
    : loop_(loop),
      fd_(fd) {}

Channel::~Channel() = default;

void Channel::handleEvent() {
    if ((revents_ & EPOLLHUP) && !(revents_ & EPOLLIN)) {
        if (close_callback_) {
            close_callback_();
        }
    }

    if (revents_ & EPOLLERR) {
        if (error_callback_) {
            error_callback_();
        }
    }

    if (revents_ & kReadEvent) {
        if (read_callback_) {
            read_callback_();
        }
    }

    if (revents_ & kWriteEvent) {
        if (write_callback_) {
            write_callback_();
        }
    }
}

void Channel::setReadCallback(EventCallback cb) {
    read_callback_ = std::move(cb);
}

void Channel::setWriteCallback(EventCallback cb) {
    write_callback_ = std::move(cb);
}

void Channel::setCloseCallback(EventCallback cb) {
    close_callback_ = std::move(cb);
}

void Channel::setErrorCallback(EventCallback cb) {
    error_callback_ = std::move(cb);
}

void Channel::enableReading() {
    events_ |= kReadEvent | EPOLLET;
    update();
}

void Channel::enableWriting() {
    events_ |= kWriteEvent | EPOLLET;
    update();
}

void Channel::disableWriting() {
    events_ &= ~kWriteEvent;
    update();
}

void Channel::disableAll() {
    events_ = 0;
    update();
}

void Channel::remove() {
    loop_->removeChannel(this);
}

int Channel::fd() const {
    return fd_;
}

std::uint32_t Channel::events() const {
    return events_;
}

void Channel::setRevents(std::uint32_t revents) {
    revents_ = revents;
}

bool Channel::isNoneEvent() const {
    return events_ == 0;
}

bool Channel::isWriting() const {
    return (events_ & kWriteEvent) != 0;
}

bool Channel::isInEpoll() const {
    return in_epoll_;
}

void Channel::setInEpoll(bool in_epoll) {
    in_epoll_ = in_epoll;
}

void Channel::update() {
    loop_->updateChannel(this);
}

} // namespace mini
