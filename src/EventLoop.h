#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

struct epoll_event;

namespace mini {

class Channel;

class EventLoop {
public:
    using Functor = std::function<void()>;
    using Duration = std::chrono::milliseconds;
    using TimePoint = std::chrono::steady_clock::time_point;

    EventLoop();
    ~EventLoop();

    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;

    void loop();
    void quit();

    void updateChannel(Channel* channel);
    void removeChannel(Channel* channel);

    void runInLoop(Functor cb);
    void queueInLoop(Functor cb);
    void runAfter(Duration delay, Functor cb);
    void runEvery(Duration interval, Functor cb);

    bool isInLoopThread() const;
    void assertInLoopThread() const;

private:
    struct Timer {
        Duration interval;
        TimePoint next;
        Functor callback;
        bool repeat;
    };

    void addWakeupFd();
    void wakeup();
    void handleWakeup();
    void doPendingFunctors();
    void runDueTimers(TimePoint now);
    int pollTimeoutMs(TimePoint now);

    int epoll_fd_ = -1;
    int wakeup_fd_ = -1;
    bool looping_ = false;
    bool quit_ = false;
    bool calling_pending_functors_ = false;
    const std::thread::id loop_thread_id_;

    std::vector<epoll_event> events_;

    mutable std::mutex mutex_;
    std::vector<Functor> pending_functors_;
    std::vector<Timer> timers_;
};

} // namespace mini
