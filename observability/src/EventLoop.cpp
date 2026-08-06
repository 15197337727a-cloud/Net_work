#include "EventLoop.h"

#include "Channel.h"
#include "Metrics.h"
#include "ScopedTimer.h"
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

using observability::Counter;
using observability::Gauge;
using observability::Histogram;
using observability::MetricsRegistry;
using observability::ScopedTimer;

constexpr int kInitialEventListSize = 128;

Counter& loopIterations() {
    static Counter& metric = MetricsRegistry::instance().counter("event_loop_iterations_total");
    return metric;
}

Counter& epollWaits() {
    static Counter& metric = MetricsRegistry::instance().counter("event_loop_epoll_wait_total");
    return metric;
}

Counter& epollWaitEintr() {
    static Counter& metric = MetricsRegistry::instance().counter("event_loop_epoll_wait_eintr_total");
    return metric;
}

Counter& epollWaitErrors() {
    static Counter& metric = MetricsRegistry::instance().counter("event_loop_epoll_wait_errors_total");
    return metric;
}

Counter& activeEvents() {
    static Counter& metric = MetricsRegistry::instance().counter("event_loop_active_events_total");
    return metric;
}

Counter& channelDispatches() {
    static Counter& metric = MetricsRegistry::instance().counter("event_loop_channel_dispatch_total");
    return metric;
}

Counter& wakeupWrites() {
    static Counter& metric = MetricsRegistry::instance().counter("event_loop_wakeup_writes_total");
    return metric;
}

Counter& wakeupReads() {
    static Counter& metric = MetricsRegistry::instance().counter("event_loop_wakeup_reads_total");
    return metric;
}

Counter& pendingFunctorsExecuted() {
    static Counter& metric = MetricsRegistry::instance().counter("event_loop_pending_functors_executed_total");
    return metric;
}

Counter& timersExecuted() {
    static Counter& metric = MetricsRegistry::instance().counter("event_loop_timers_executed_total");
    return metric;
}

Gauge& activeEventsGauge() {
    static Gauge& metric = MetricsRegistry::instance().gauge("event_loop_active_events");
    return metric;
}

Gauge& pendingFunctorsGauge() {
    static Gauge& metric = MetricsRegistry::instance().gauge("event_loop_pending_functors");
    return metric;
}

Gauge& timersGauge() {
    static Gauge& metric = MetricsRegistry::instance().gauge("event_loop_timers");
    return metric;
}

Histogram& loopIterationMs() {
    static Histogram& metric = MetricsRegistry::instance().histogram("event_loop_iteration_duration_ms");
    return metric;
}

Histogram& epollWaitMs() {
    static Histogram& metric = MetricsRegistry::instance().histogram("event_loop_epoll_wait_duration_ms");
    return metric;
}

Histogram& channelDispatchMs() {
    static Histogram& metric = MetricsRegistry::instance().histogram("event_loop_channel_dispatch_duration_ms");
    return metric;
}

Histogram& pendingFunctorsBatchMs() {
    static Histogram& metric = MetricsRegistry::instance().histogram("event_loop_pending_functors_batch_duration_ms");
    return metric;
}

Histogram& timersBatchMs() {
    static Histogram& metric = MetricsRegistry::instance().histogram("event_loop_timers_batch_duration_ms");
    return metric;
}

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
        ScopedTimer iteration_timer(loopIterationMs());
        loopIterations().increment();

        const TimePoint now = std::chrono::steady_clock::now();
        const int timeout_ms = pollTimeoutMs(now);

        epollWaits().increment();
        int n = -1;
        {
            ScopedTimer timer(epollWaitMs());
            n = ::epoll_wait(epoll_fd_, events_.data(), static_cast<int>(events_.size()), timeout_ms);
        }

        if (n == -1) {
            if (errno == EINTR) {
                epollWaitEintr().increment();
                continue;
            }
            epollWaitErrors().increment();
            throwSystemError("epoll_wait");
        }

        activeEvents().increment(static_cast<std::uint64_t>(n));
        activeEventsGauge().set(static_cast<double>(n));

        for (int i = 0; i < n; ++i) {
            if (events_[i].data.ptr == nullptr) {
                handleWakeup();
                continue;
            }

            auto* channel = static_cast<Channel*>(events_[i].data.ptr);
            channel->setRevents(events_[i].events);

            channelDispatches().increment();
            ScopedTimer dispatch_timer(channelDispatchMs());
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
    std::size_t pending = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        pending_functors_.push_back(std::move(cb));
        pending = pending_functors_.size();
    }
    pendingFunctorsGauge().set(static_cast<double>(pending));

    if (!isInLoopThread() || calling_pending_functors_) {
        wakeup();
    }
}

void EventLoop::runAfter(Duration delay, Functor cb) {
    const TimePoint next = std::chrono::steady_clock::now() + delay;
    std::size_t timer_count = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        timers_.push_back(Timer{delay, next, std::move(cb), false});
        timer_count = timers_.size();
    }
    timersGauge().set(static_cast<double>(timer_count));
    wakeup();
}

void EventLoop::runEvery(Duration interval, Functor cb) {
    const TimePoint next = std::chrono::steady_clock::now() + interval;
    std::size_t timer_count = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        timers_.push_back(Timer{interval, next, std::move(cb), true});
        timer_count = timers_.size();
    }
    timersGauge().set(static_cast<double>(timer_count));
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
    if (n == static_cast<ssize_t>(sizeof(one))) {
        wakeupWrites().increment();
    }
}

void EventLoop::handleWakeup() {
    while (true) {
        std::uint64_t value = 0;
        ssize_t n = ::read(wakeup_fd_, &value, sizeof(value));
        if (n == static_cast<ssize_t>(sizeof(value))) {
            wakeupReads().increment();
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
    pendingFunctorsGauge().set(0.0);

    if (!functors.empty()) {
        pendingFunctorsExecuted().increment(static_cast<std::uint64_t>(functors.size()));
        ScopedTimer timer(pendingFunctorsBatchMs());
        for (const Functor& functor : functors) {
            functor();
        }
    }

    calling_pending_functors_ = false;
}

void EventLoop::runDueTimers(TimePoint now) {
    std::vector<Functor> due;
    std::size_t timer_count = 0;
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
        timer_count = timers_.size();
    }
    timersGauge().set(static_cast<double>(timer_count));

    if (!due.empty()) {
        timersExecuted().increment(static_cast<std::uint64_t>(due.size()));
        ScopedTimer timer(timersBatchMs());
        for (const Functor& functor : due) {
            functor();
        }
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
