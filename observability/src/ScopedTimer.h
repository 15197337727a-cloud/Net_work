#pragma once

#include "Metrics.h"

#include <chrono>

namespace mini {
namespace observability {

class ScopedTimer {
public:
    explicit ScopedTimer(Histogram& histogram)
        : histogram_(histogram),
          start_(std::chrono::steady_clock::now()) {}

    ScopedTimer(const ScopedTimer&) = delete;
    ScopedTimer& operator=(const ScopedTimer&) = delete;

    ~ScopedTimer() {
        const auto end = std::chrono::steady_clock::now();
        const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start_).count();
        histogram_.observe(static_cast<double>(ns) / 1000000.0);
    }

private:
    Histogram& histogram_;
    std::chrono::steady_clock::time_point start_;
};

} // namespace observability
} // namespace mini
