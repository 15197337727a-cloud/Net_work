#include "Metrics.h"

#include <algorithm>
#include <iomanip>
#include <sstream>

namespace mini {
namespace observability {

void Counter::increment(std::uint64_t value) {
    value_.fetch_add(value, std::memory_order_relaxed);
}

std::uint64_t Counter::value() const {
    return value_.load(std::memory_order_relaxed);
}

void Gauge::set(double value) {
    std::lock_guard<std::mutex> lock(mutex_);
    value_ = value;
}

void Gauge::increment(double value) {
    std::lock_guard<std::mutex> lock(mutex_);
    value_ += value;
}

void Gauge::decrement(double value) {
    std::lock_guard<std::mutex> lock(mutex_);
    value_ -= value;
}

double Gauge::value() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return value_;
}

Histogram::Histogram(std::vector<double> buckets)
    : buckets_(std::move(buckets)),
      bucket_counts_(buckets_.size(), 0) {
    std::sort(buckets_.begin(), buckets_.end());
}

void Histogram::observe(double value) {
    std::lock_guard<std::mutex> lock(mutex_);
    ++count_;
    sum_ += value;

    for (std::size_t i = 0; i < buckets_.size(); ++i) {
        if (value <= buckets_[i]) {
            ++bucket_counts_[i];
            return;
        }
    }
}

std::vector<double> Histogram::buckets() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return buckets_;
}

std::vector<std::uint64_t> Histogram::bucketCounts() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return bucket_counts_;
}

double Histogram::sum() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return sum_;
}

std::uint64_t Histogram::count() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return count_;
}

MetricsRegistry& MetricsRegistry::instance() {
    static MetricsRegistry registry;
    return registry;
}

Counter& MetricsRegistry::counter(const std::string& name) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& item = counters_[name];
    if (!item) {
        item = std::make_unique<Counter>();
    }
    return *item;
}

Gauge& MetricsRegistry::gauge(const std::string& name) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& item = gauges_[name];
    if (!item) {
        item = std::make_unique<Gauge>();
    }
    return *item;
}

Histogram& MetricsRegistry::histogram(const std::string& name) {
    return histogram(name, defaultLatencyBucketsMs());
}

Histogram& MetricsRegistry::histogram(const std::string& name, std::vector<double> buckets) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& item = histograms_[name];
    if (!item) {
        item = std::make_unique<Histogram>(std::move(buckets));
    }
    return *item;
}

std::string MetricsRegistry::renderPrometheus() const {
    std::vector<std::pair<std::string, std::uint64_t>> counters;
    std::vector<std::pair<std::string, double>> gauges;

    struct HistogramSnapshot {
        std::string name;
        std::vector<double> buckets;
        std::vector<std::uint64_t> bucket_counts;
        double sum;
        std::uint64_t count;
    };
    std::vector<HistogramSnapshot> histograms;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        counters.reserve(counters_.size());
        for (const auto& item : counters_) {
            counters.push_back({item.first, item.second->value()});
        }

        gauges.reserve(gauges_.size());
        for (const auto& item : gauges_) {
            gauges.push_back({item.first, item.second->value()});
        }

        histograms.reserve(histograms_.size());
        for (const auto& item : histograms_) {
            histograms.push_back(HistogramSnapshot{
                item.first,
                item.second->buckets(),
                item.second->bucketCounts(),
                item.second->sum(),
                item.second->count()
            });
        }
    }

    std::sort(counters.begin(), counters.end());
    std::sort(gauges.begin(), gauges.end());
    std::sort(histograms.begin(), histograms.end(), [](const auto& lhs, const auto& rhs) {
        return lhs.name < rhs.name;
    });

    std::ostringstream out;
    out << std::fixed << std::setprecision(6);

    for (const auto& item : counters) {
        out << "# TYPE " << item.first << " counter\n";
        out << item.first << ' ' << item.second << "\n";
    }

    for (const auto& item : gauges) {
        out << "# TYPE " << item.first << " gauge\n";
        out << item.first << ' ' << item.second << "\n";
    }

    for (const auto& item : histograms) {
        out << "# TYPE " << item.name << " histogram\n";
        std::uint64_t cumulative = 0;
        for (std::size_t i = 0; i < item.buckets.size(); ++i) {
            cumulative += item.bucket_counts[i];
            out << item.name << "_bucket{le=\"" << item.buckets[i] << "\"} " << cumulative << "\n";
        }
        out << item.name << "_bucket{le=\"+Inf\"} " << item.count << "\n";
        out << item.name << "_sum " << item.sum << "\n";
        out << item.name << "_count " << item.count << "\n";
    }

    return out.str();
}

std::vector<double> defaultLatencyBucketsMs() {
    return {0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0};
}

std::vector<double> defaultSizeBucketsBytes() {
    return {64.0, 128.0, 256.0, 512.0, 1024.0, 4096.0, 16384.0, 65536.0, 262144.0, 1048576.0, 4194304.0};
}

} // namespace observability
} // namespace mini
