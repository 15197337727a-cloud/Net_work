#include "Buffer.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <sys/socket.h>
#include <unistd.h>

namespace mini {

namespace {

constexpr std::size_t kInitialSize = 4096;

} // namespace

Buffer::Buffer(std::size_t max_readable_bytes)
    : buffer_(kInitialSize),
      max_readable_bytes_(max_readable_bytes) {}

std::size_t Buffer::readableBytes() const {
    return writer_index_ - reader_index_;
}

std::size_t Buffer::writableBytes() const {
    return buffer_.size() - writer_index_;
}

std::size_t Buffer::prependableBytes() const {
    return reader_index_;
}

std::size_t Buffer::maxReadableBytes() const {
    return max_readable_bytes_;
}

const char* Buffer::peek() const {
    return begin() + reader_index_;
}

char* Buffer::beginWrite() {
    return begin() + writer_index_;
}

const char* Buffer::beginWrite() const {
    return begin() + writer_index_;
}

bool Buffer::canAppend(std::size_t len) const {
    return readableBytes() <= max_readable_bytes_ &&
           len <= max_readable_bytes_ - readableBytes();
}

void Buffer::append(const char* data, std::size_t len) {
    if (!canAppend(len)) {
        throw std::length_error("buffer readable bytes limit exceeded");
    }
    ensureWritableBytes(len);
    std::copy(data, data + len, beginWrite());
    writer_index_ += len;
}

void Buffer::append(const std::string& data) {
    append(data.data(), data.size());
}

void Buffer::retrieve(std::size_t len) {
    if (len < readableBytes()) {
        reader_index_ += len;
    } else {
        retrieveAll();
    }
}

void Buffer::retrieveAll() {
    reader_index_ = 0;
    writer_index_ = 0;
}

std::string Buffer::retrieveAsString(std::size_t len) {
    len = std::min(len, readableBytes());
    std::string result(peek(), len);
    retrieve(len);
    return result;
}

std::string Buffer::retrieveAllAsString() {
    return retrieveAsString(readableBytes());
}

bool Buffer::findChar(char ch) const {
    return std::find(peek(), beginWrite(), ch) != beginWrite();
}

ssize_t Buffer::readFd(int fd, int* saved_errno, std::size_t budget) {
    char stack_buffer[8192];
    const std::size_t want = std::min<std::size_t>(sizeof(stack_buffer), budget);
    ssize_t n = ::read(fd, stack_buffer, want);
    if (n > 0) {
        if (!canAppend(static_cast<std::size_t>(n))) {
            *saved_errno = EMSGSIZE;
            return -1;
        }
        append(stack_buffer, static_cast<std::size_t>(n));
    } else if (n < 0) {
        *saved_errno = errno;
    }
    return n;
}

ssize_t Buffer::writeFd(int fd, int* saved_errno, std::size_t budget) {
    const std::size_t nreadable = readableBytes();
    const std::size_t want = std::min(nreadable, budget);
    if (want == 0) {
        return 0;
    }

    ssize_t n = ::send(fd, peek(), want, MSG_NOSIGNAL);
    if (n > 0) {
        retrieve(static_cast<std::size_t>(n));
    } else if (n < 0) {
        *saved_errno = errno;
    }
    return n;
}

char* Buffer::begin() {
    return buffer_.data();
}

const char* Buffer::begin() const {
    return buffer_.data();
}

void Buffer::ensureWritableBytes(std::size_t len) {
    if (writableBytes() < len) {
        makeSpace(len);
    }
}

void Buffer::makeSpace(std::size_t len) {
    if (writableBytes() + prependableBytes() < len) {
        buffer_.resize(writer_index_ + len);
        return;
    }

    const std::size_t readable = readableBytes();
    std::copy(begin() + reader_index_, begin() + writer_index_, begin());
    reader_index_ = 0;
    writer_index_ = readable;
}

} // namespace mini
