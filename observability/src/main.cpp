#include "Buffer.h"
#include "Channel.h"
#include "EventLoop.h"
#include "Metrics.h"
#include "TcpServer.h"

#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <sys/eventfd.h>
#include <unistd.h>

using namespace mini;

namespace {

using observability::Counter;
using observability::Histogram;
using observability::MetricsRegistry;

int g_signal_fd = -1;

Counter& metricsDumps() {
    static Counter& metric = MetricsRegistry::instance().counter("observability_metrics_dumps_total");
    return metric;
}

Counter& echoMessages() {
    static Counter& metric = MetricsRegistry::instance().counter("app_echo_messages_total");
    return metric;
}

Histogram& echoMessageBytes() {
    static Histogram& metric = MetricsRegistry::instance().histogram(
        "app_echo_message_bytes",
        observability::defaultSizeBucketsBytes()
    );
    return metric;
}

void dumpMetrics() {
    metricsDumps().increment();
    std::cerr << "\n# metrics snapshot\n"
              << MetricsRegistry::instance().renderPrometheus()
              << "# end metrics snapshot\n";
}

void signalHandler(int) {
    const int saved = errno;
    if (g_signal_fd != -1) {
        std::uint64_t one = 1;
        (void)::write(g_signal_fd, &one, sizeof(one));
    }
    errno = saved;
}

std::uint16_t parsePort(int argc, char* argv[]) {
    if (argc <= 1) {
        return 9090;
    }

    int port = 0;
    try {
        std::size_t consumed = 0;
        port = std::stoi(argv[1], &consumed);
        if (argv[1][consumed] != '\0') {
            throw std::invalid_argument("trailing characters");
        }
    } catch (const std::exception&) {
        throw std::invalid_argument("port must be an integer in [1, 65535]");
    }

    if (port < 1 || port > 65535) {
        throw std::invalid_argument("port must be in [1, 65535]");
    }
    return static_cast<std::uint16_t>(port);
}

void installSignalHandlers() {
    struct sigaction action {};
    action.sa_handler = signalHandler;
    sigemptyset(&action.sa_mask);

    if (::sigaction(SIGINT, &action, nullptr) == -1) {
        throw std::runtime_error("sigaction(SIGINT) failed");
    }
    if (::sigaction(SIGTERM, &action, nullptr) == -1) {
        throw std::runtime_error("sigaction(SIGTERM) failed");
    }
}

} // namespace

int main(int argc, char* argv[]) {
    try {
        const std::uint16_t port = parsePort(argc, argv);

        EventLoop loop;
        TcpServer server(&loop, port);

        server.setConnectionCallback([](const TcpConnection::Ptr& conn) {
            std::cerr << "connection established " << conn->name() << '\n';
        });

        server.setMessageCallback([](const TcpConnection::Ptr& conn, Buffer* input) {
            /*
             * Keep the loop bounded. This callback only records lightweight
             * metrics and moves bytes from input buffer to output buffer.
             */
            std::string message = input->retrieveAllAsString();
            echoMessages().increment();
            echoMessageBytes().observe(static_cast<double>(message.size()));
            conn->send(message);
        });

        int signal_fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (signal_fd == -1) {
            throw std::runtime_error("eventfd for signal failed");
        }
        g_signal_fd = signal_fd;
        installSignalHandlers();

        Channel signal_channel(&loop, signal_fd);
        signal_channel.setReadCallback([&] {
            while (true) {
                std::uint64_t value = 0;
                ssize_t n = ::read(signal_fd, &value, sizeof(value));
                if (n == static_cast<ssize_t>(sizeof(value))) {
                    continue;
                }
                if (n == -1 && errno == EINTR) {
                    continue;
                }
                break;
            }
            std::cerr << "shutdown requested\n";
            dumpMetrics();
            server.stop();
            loop.quit();
        });
        signal_channel.enableReading();

        loop.runEvery(std::chrono::seconds(10), [] {
            dumpMetrics();
        });

        server.start();
        std::cerr << "mini reactor echo server listening on 0.0.0.0:" << port << '\n';
        loop.loop();

        signal_channel.disableAll();
        signal_channel.remove();
        g_signal_fd = -1;
        ::close(signal_fd);
    } catch (const std::exception& ex) {
        std::cerr << "fatal: " << ex.what() << '\n';
        return 1;
    }

    return 0;
}
