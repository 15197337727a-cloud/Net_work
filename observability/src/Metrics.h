#pragma once

#include <atomic>
#include <cstdint>
#include <iosfwd>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace mini {
namespace observability {

class Counter {
public:
    void increment(std::uint64_t value = 1);
    std::uint64_t value() const;

private:
    std::atomic<std::uint64_t> value_ {0};
};

class Gauge {
public:
    void set(double value);
    void increment(double value = 1.0);
    void decrement(double value = 1.0);
    double value() const;

private:
    mutable std::mutex mutex_;
    double value_ = 0.0;
};

class Histogram {
public:
    explicit Histogram(std::vector<double> buckets);

    void observe(double value);

    std::vector<double> buckets() const;
    std::vector<std::uint64_t> bucketCounts() const;
    double sum() const;
    std::uint64_t count() const;

private:
    mutable std::mutex mutex_;
    std::vector<double> buckets_;
    std::vector<std::uint64_t> bucket_counts_;
    double sum_ = 0.0;
    std::uint64_t count_ = 0;
};

class MetricsRegistry {
public:
    static MetricsRegistry& instance();

    Counter& counter(const std::string& name);
    Gauge& gauge(const std::string& name);
    Histogram& histogram(const std::string& name);
    Histogram& histogram(const std::string& name, std::vector<double> buckets);

    std::string renderPrometheus() const;

private:
    MetricsRegistry() = default;

    mutable std::mutex mutex_;
    std::unordered_map<std::string, std::unique_ptr<Counter>> counters_;
    std::unordered_map<std::string, std::unique_ptr<Gauge>> gauges_;
    std::unordered_map<std::string, std::unique_ptr<Histogram>> histograms_;
};

std::vector<double> defaultLatencyBucketsMs();
std::vector<double> defaultSizeBucketsBytes();

} // namespace observability
} // namespace mini
