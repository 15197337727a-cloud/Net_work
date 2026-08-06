#include "EventLoop.h"

#include "Channel.h"
#include "SocketUtil.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

namespace mini {

namespace {

constexpr int kInitialEventListSize = 128;

} // namespace

EventLoop::EventLoop()
    : loop_thread_id_(std::this_thread::get_id()),
      events_(kInitialEventListSize) {
    epoll_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd_ == -1) {
        throwSystemError("epoll_create1");
    }

    wakeup_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (wakeup_fd_ == -1) {
        const int saved = errno;
        ::close(epoll_fd_);
        errno = saved;
        throwSystemError("eventfd");
    }

    addWakeupFd();
}

EventLoop::~EventLoop() {
    ::close(wakeup_fd_);
    ::close(epoll_fd_);
}

void EventLoop::loop() {
    assertInLoopThread();
    looping_ = true;
    quit_ = false;

    while (!quit_) {
        const TimePoint now = std::chrono::steady_clock::now();
        const int timeout_ms = pollTimeoutMs(now);

        int n = ::epoll_wait(epoll_fd_, events_.data(), static_cast<int>(events_.size()), timeout_ms);
        if (n == -1) {
            if (errno == EINTR) {
                continue;
            }
            throwSystemError("epoll_wait");
        }

        for (int i = 0; i < n; ++i) {
            if (events_[i].data.ptr == nullptr) {
                handleWakeup();
                continue;
            }

            auto* channel = static_cast<Channel*>(events_[i].data.ptr);
            channel->setRevents(events_[i].events);
            channel->handleEvent();
        }

        if (static_cast<std::size_t>(n) == events_.size()) {
            events_.resize(events_.size() * 2);
        }

        doPendingFunctors();
        runDueTimers(std::chrono::steady_clock::now());
    }

    looping_ = false;
}

void EventLoop::quit() {
    quit_ = true;
    if (!isInLoopThread()) {
        wakeup();
    }
}

void EventLoop::updateChannel(Channel* channel) {
    assertInLoopThread();

    epoll_event event {};
    event.events = channel->events();
    event.data.ptr = channel;

    if (channel->isInEpoll()) {
        if (channel->isNoneEvent()) {
            int rc = ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, channel->fd(), nullptr);
            if (rc == -1 && errno != ENOENT) {
                throwSystemError("epoll_ctl(DEL)");
            }
            channel->setInEpoll(false);
            return;
        }

        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, channel->fd(), &event) == -1) {
            throwSystemError("epoll_ctl(MOD)");
        }
        return;
    }

    if (!channel->isNoneEvent()) {
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, channel->fd(), &event) == -1) {
            throwSystemError("epoll_ctl(ADD)");
        }
        channel->setInEpoll(true);
    }
}

void EventLoop::removeChannel(Channel* channel) {
    assertInLoopThread();
    if (!channel->isInEpoll()) {
        return;
    }

    int rc = ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, channel->fd(), nullptr);
    if (rc == -1 && errno != ENOENT && errno != EBADF) {
        throwSystemError("epoll_ctl(DEL)");
    }
    channel->setInEpoll(false);
}

void EventLoop::runInLoop(Functor cb) {
    if (isInLoopThread()) {
        cb();
    } else {
        queueInLoop(std::move(cb));
    }
}

void EventLoop::queueInLoop(Functor cb) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        pending_functors_.push_back(std::move(cb));
    }

    if (!isInLoopThread() || calling_pending_functors_) {
        wakeup();
    }
}

void EventLoop::runAfter(Duration delay, Functor cb) {
    const TimePoint next = std::chrono::steady_clock::now() + delay;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        timers_.push_back(Timer{delay, next, std::move(cb), false});
    }
    wakeup();
}

void EventLoop::runEvery(Duration interval, Functor cb) {
    const TimePoint next = std::chrono::steady_clock::now() + interval;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        timers_.push_back(Timer{interval, next, std::move(cb), true});
    }
    wakeup();
}

bool EventLoop::isInLoopThread() const {
    return loop_thread_id_ == std::this_thread::get_id();
}

void EventLoop::assertInLoopThread() const {
    if (!isInLoopThread()) {
        throw std::runtime_error("EventLoop used from a different thread");
    }
}

void EventLoop::addWakeupFd() {
    epoll_event event {};
    event.events = EPOLLIN | EPOLLET;
    event.data.ptr = nullptr;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, wakeup_fd_, &event) == -1) {
        throwSystemError("epoll_ctl(ADD wakeup)");
    }
}

void EventLoop::wakeup() {
    std::uint64_t one = 1;
    ssize_t n = ::write(wakeup_fd_, &one, sizeof(one));
    (void)n;
}

void EventLoop::handleWakeup() {
    while (true) {
        std::uint64_t value = 0;
        ssize_t n = ::read(wakeup_fd_, &value, sizeof(value));
        if (n == static_cast<ssize_t>(sizeof(value))) {
            continue;
        }
        if (n == -1 && errno == EINTR) {
            continue;
        }
        if (n == -1 && isWouldBlock(errno)) {
            break;
        }
        break;
    }
}

void EventLoop::doPendingFunctors() {
    std::vector<Functor> functors;
    calling_pending_functors_ = true;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        functors.swap(pending_functors_);
    }

    for (const Functor& functor : functors) {
        functor();
    }
    calling_pending_functors_ = false;
}

void EventLoop::runDueTimers(TimePoint now) {
    std::vector<Functor> due;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (Timer& timer : timers_) {
            if (timer.next <= now) {
                due.push_back(timer.callback);
                if (timer.repeat) {
                    timer.next = now + timer.interval;
                } else {
                    timer.next = TimePoint::max();
                }
            }
        }

        timers_.erase(
            std::remove_if(timers_.begin(), timers_.end(), [](const Timer& timer) {
                return !timer.repeat && timer.next == TimePoint::max();
            }),
            timers_.end()
        );
    }

    for (const Functor& functor : due) {
        functor();
    }
}

int EventLoop::pollTimeoutMs(TimePoint now) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!pending_functors_.empty()) {
        return 0;
    }

    if (timers_.empty()) {
        return 1000;
    }

    auto next = std::min_element(timers_.begin(), timers_.end(), [](const Timer& lhs, const Timer& rhs) {
        return lhs.next < rhs.next;
    });

    if (next->next <= now) {
        return 0;
    }

    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(next->next - now).count();
    return static_cast<int>(std::max<std::int64_t>(1, ms));
}

} // namespace mini
