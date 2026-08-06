#pragma once

#ifndef __linux__
#error "mini reactor uses Linux epoll and must be compiled on Linux."
#endif

#include <arpa/inet.h>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <stdexcept>
#include <string>
#include <system_error>
#include <sys/socket.h>
#include <unistd.h>

namespace mini {

inline bool isWouldBlock(int err) {
    return err == EAGAIN || err == EWOULDBLOCK;
}

[[noreturn]] inline void throwSystemError(const std::string& what) {
    throw std::system_error(errno, std::generic_category(), what);
}

inline int retryFcntl(int fd, int cmd, int arg = 0) {
    int rc = -1;
    do {
        rc = ::fcntl(fd, cmd, arg);
    } while (rc == -1 && errno == EINTR);
    return rc;
}

inline void setNonBlocking(int fd) {
    int flags = retryFcntl(fd, F_GETFL);
    if (flags == -1) {
        throwSystemError("fcntl(F_GETFL)");
    }
    if (retryFcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1) {
        throwSystemError("fcntl(F_SETFL, O_NONBLOCK)");
    }
}

inline void setCloseOnExec(int fd) {
    int flags = retryFcntl(fd, F_GETFD);
    if (flags == -1) {
        throwSystemError("fcntl(F_GETFD)");
    }
    if (retryFcntl(fd, F_SETFD, flags | FD_CLOEXEC) == -1) {
        throwSystemError("fcntl(F_SETFD, FD_CLOEXEC)");
    }
}

inline int createNonblockingSocket() {
    int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd == -1 && errno == EINVAL) {
        fd = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd != -1) {
            setNonBlocking(fd);
            setCloseOnExec(fd);
        }
    }
    if (fd == -1) {
        throwSystemError("socket");
    }
    return fd;
}

inline int createListenSocket(std::uint16_t port, int backlog) {
    int fd = createNonblockingSocket();

    int reuse = 1;
    if (::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) == -1) {
        const int saved = errno;
        ::close(fd);
        errno = saved;
        throwSystemError("setsockopt(SO_REUSEADDR)");
    }

    sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == -1) {
        const int saved = errno;
        ::close(fd);
        errno = saved;
        throwSystemError("bind");
    }

    if (::listen(fd, backlog) == -1) {
        const int saved = errno;
        ::close(fd);
        errno = saved;
        throwSystemError("listen");
    }

    return fd;
}

inline std::string sockaddrToString(const sockaddr_in& addr) {
    char ip[INET_ADDRSTRLEN] = {};
    const char* text = ::inet_ntop(AF_INET, &addr.sin_addr, ip, sizeof(ip));
    return std::string(text == nullptr ? "unknown" : text) +
           ":" + std::to_string(ntohs(addr.sin_port));
}

inline std::uint32_t ipv4Key(const sockaddr_in& addr) {
    return addr.sin_addr.s_addr;
}

} // namespace mini
