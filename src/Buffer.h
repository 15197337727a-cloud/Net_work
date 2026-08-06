#pragma once

#include <cstddef>
#include <string>
#include <vector>

namespace mini {

class Buffer {
public:
    explicit Buffer(std::size_t max_readable_bytes = 4 * 1024 * 1024);

    std::size_t readableBytes() const;
    std::size_t writableBytes() const;
    std::size_t prependableBytes() const;
    std::size_t maxReadableBytes() const;

    const char* peek() const;
    char* beginWrite();
    const char* beginWrite() const;

    bool canAppend(std::size_t len) const;
    void append(const char* data, std::size_t len);
    void append(const std::string& data);

    void retrieve(std::size_t len);
    void retrieveAll();
    std::string retrieveAsString(std::size_t len);
    std::string retrieveAllAsString();

    bool findChar(char ch) const;

    ssize_t readFd(int fd, int* saved_errno, std::size_t budget);
    ssize_t writeFd(int fd, int* saved_errno, std::size_t budget);

private:
    char* begin();
    const char* begin() const;
    void ensureWritableBytes(std::size_t len);
    void makeSpace(std::size_t len);

    std::vector<char> buffer_;
    std::size_t reader_index_ = 0;
    std::size_t writer_index_ = 0;
    std::size_t max_readable_bytes_;
};

} // namespace mini
