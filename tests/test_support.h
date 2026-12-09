#pragma once

#include <arpa/inet.h>
#include <cerrno>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <unistd.h>
#include <utility>

namespace test_support {

class ScopedSocket {
public:
    explicit ScopedSocket(int fd = -1) : fd_(fd) {}
    ~ScopedSocket() {
        if (fd_ != -1) {
            close(fd_);
        }
    }

    ScopedSocket(const ScopedSocket&) = delete;
    ScopedSocket& operator=(const ScopedSocket&) = delete;

    ScopedSocket(ScopedSocket&& other) noexcept
        : fd_(std::exchange(other.fd_, -1)) {}
    ScopedSocket& operator=(ScopedSocket&& other) noexcept {
        if (this != &other) {
            reset();
            fd_ = std::exchange(other.fd_, -1);
        }
        return *this;
    }

    int get() const { return fd_; }
    explicit operator bool() const { return fd_ >= 0; }

    void reset(int fd = -1) {
        if (fd_ != -1) {
            close(fd_);
        }
        fd_ = fd;
    }

private:
    int fd_;
};

class LoopbackListener {
public:
    explicit LoopbackListener(int backlog = 1)
        : socket_(socket(AF_INET, SOCK_STREAM, 0)) {
        if (!socket_) {
            throw std::runtime_error("Could not create loopback listener");
        }

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = 0;
        if (bind(socket_.get(), reinterpret_cast<sockaddr*>(&address),
                 sizeof(address)) == -1) {
            throw std::runtime_error("Could not bind loopback listener");
        }
        if (listen(socket_.get(), backlog) == -1) {
            throw std::runtime_error("Could not listen on loopback socket");
        }

        socklen_t address_size = sizeof(address);
        if (getsockname(socket_.get(), reinterpret_cast<sockaddr*>(&address),
                        &address_size) == -1) {
            throw std::runtime_error("Could not inspect loopback listener");
        }
        port_ = ntohs(address.sin_port);
    }

    int fd() const { return socket_.get(); }
    std::uint16_t port() const { return port_; }

private:
    ScopedSocket socket_;
    std::uint16_t port_ = 0;
};

inline std::uint16_t reserve_loopback_port() {
    ScopedSocket socket_fd(socket(AF_INET, SOCK_STREAM, 0));
    if (!socket_fd) {
        throw std::runtime_error("Could not create loopback port probe");
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;
    if (bind(socket_fd.get(), reinterpret_cast<sockaddr*>(&address),
             sizeof(address)) == -1) {
        throw std::runtime_error("Could not bind loopback port probe");
    }

    socklen_t address_size = sizeof(address);
    if (getsockname(socket_fd.get(), reinterpret_cast<sockaddr*>(&address),
                    &address_size) == -1) {
        throw std::runtime_error("Could not inspect loopback port probe");
    }
    return ntohs(address.sin_port);
}

inline void append_length_prefixed_frame(std::string& output,
                                         std::string_view payload) {
    if (payload.size() > UINT32_MAX) {
        throw std::length_error("Test frame payload exceeds 32-bit length");
    }
    const auto size = static_cast<std::uint32_t>(payload.size());
    output.push_back(static_cast<char>((size >> 24) & 0xff));
    output.push_back(static_cast<char>((size >> 16) & 0xff));
    output.push_back(static_cast<char>((size >> 8) & 0xff));
    output.push_back(static_cast<char>(size & 0xff));
    output.append(payload);
}

inline void send_all(int fd, std::string_view data) {
    std::size_t offset = 0;
    while (offset < data.size()) {
        const ssize_t sent = send(fd, data.data() + offset, data.size() - offset, 0);
        if (sent == -1 && errno == EINTR) {
            continue;
        }
        if (sent <= 0) {
            throw std::runtime_error("Could not send test socket data");
        }
        offset += static_cast<std::size_t>(sent);
    }
}

inline void receive_exact(int fd, char* output, std::size_t size) {
    std::size_t offset = 0;
    while (offset < size) {
        const ssize_t received = recv(fd, output + offset, size - offset, 0);
        if (received == -1 && errno == EINTR) {
            continue;
        }
        if (received <= 0) {
            throw std::runtime_error("Could not receive exact test socket data");
        }
        offset += static_cast<std::size_t>(received);
    }
}

inline std::string receive_length_prefixed_frame(int fd) {
    char prefix[sizeof(std::uint32_t)];
    receive_exact(fd, prefix, sizeof(prefix));
    const auto* bytes = reinterpret_cast<const unsigned char*>(prefix);
    const std::uint32_t size =
        (static_cast<std::uint32_t>(bytes[0]) << 24) |
        (static_cast<std::uint32_t>(bytes[1]) << 16) |
        (static_cast<std::uint32_t>(bytes[2]) << 8) |
        static_cast<std::uint32_t>(bytes[3]);
    std::string payload(size, '\0');
    receive_exact(fd, payload.data(), payload.size());
    return payload;
}

}  // namespace test_support
