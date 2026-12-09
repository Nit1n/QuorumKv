#include "quorumkv/health_monitor.h"

#include "quorumkv/file_descriptor.h"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <utility>

namespace quorumkv {
namespace {

constexpr std::size_t frame_prefix_size = sizeof(std::uint32_t);
constexpr std::size_t maximum_frame_size = 64 * 1024;
constexpr std::string_view health_request = "HEALTH";
constexpr std::string_view healthy_response = "OK HEALTHY";

void append_frame_size(std::string& output, std::uint32_t size) {
    output.push_back(static_cast<char>((size >> 24) & 0xff));
    output.push_back(static_cast<char>((size >> 16) & 0xff));
    output.push_back(static_cast<char>((size >> 8) & 0xff));
    output.push_back(static_cast<char>(size & 0xff));
}

std::uint32_t decode_frame_size(const char* prefix) {
    const auto* bytes = reinterpret_cast<const unsigned char*>(prefix);
    return (static_cast<std::uint32_t>(bytes[0]) << 24) |
           (static_cast<std::uint32_t>(bytes[1]) << 16) |
           (static_cast<std::uint32_t>(bytes[2]) << 8) |
           static_cast<std::uint32_t>(bytes[3]);
}

bool wait_for_socket(int fd, short events,
                     std::chrono::steady_clock::time_point deadline,
                     std::string& error) {
    while (true) {
        const auto remaining = deadline - std::chrono::steady_clock::now();
        if (remaining <= std::chrono::steady_clock::duration::zero()) {
            error = "Health check timed out";
            return false;
        }

        const auto remaining_ms =
            std::chrono::ceil<std::chrono::milliseconds>(remaining).count();
        const int timeout_ms = static_cast<int>(
            std::min<std::int64_t>(remaining_ms, std::numeric_limits<int>::max()));
        pollfd descriptor{fd, events, 0};
        const int result = poll(&descriptor, 1, timeout_ms);
        if (result > 0) {
            if ((descriptor.revents & events) != 0) {
                return true;
            }
            if ((descriptor.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                int socket_error = 0;
                socklen_t error_size = sizeof(socket_error);
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &socket_error,
                               &error_size) == 0 &&
                    socket_error != 0) {
                    error = std::string("Health-check socket failed: ") +
                            std::strerror(socket_error);
                } else {
                    error = "Health-check socket closed unexpectedly";
                }
                return false;
            }
            continue;
        }
        if (result == 0) {
            error = "Health check timed out";
            return false;
        }
        if (errno == EINTR) {
            continue;
        }
        error = std::string("Could not poll health-check socket: ") +
                std::strerror(errno);
        return false;
    }
}

bool send_all(int fd, std::string_view bytes,
              std::chrono::steady_clock::time_point deadline,
              std::string& error) {
    std::size_t offset = 0;
    while (offset < bytes.size()) {
        if (!wait_for_socket(fd, POLLOUT, deadline, error)) {
            return false;
        }
        const ssize_t sent =
            send(fd, bytes.data() + offset, bytes.size() - offset, 0);
        if (sent > 0) {
            offset += static_cast<std::size_t>(sent);
        } else if (sent == -1 &&
                   (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
            continue;
        } else {
            error = sent == 0
                        ? "Health-check socket closed while sending"
                        : std::string("Could not send health check: ") +
                              std::strerror(errno);
            return false;
        }
    }
    return true;
}

bool receive_exact(int fd, char* output, std::size_t size,
                   std::chrono::steady_clock::time_point deadline,
                   std::string& error) {
    std::size_t offset = 0;
    while (offset < size) {
        if (!wait_for_socket(fd, POLLIN, deadline, error)) {
            return false;
        }
        const ssize_t received = recv(fd, output + offset, size - offset, 0);
        if (received > 0) {
            offset += static_cast<std::size_t>(received);
        } else if (received == -1 &&
                   (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
            continue;
        } else {
            error = received == 0
                        ? "Node closed the connection before replying"
                        : std::string("Could not receive health response: ") +
                              std::strerror(errno);
            return false;
        }
    }
    return true;
}

}  // namespace

HealthCheckResult check_node_health(const Node& node,
                                    std::chrono::milliseconds timeout) {
    if (timeout <= std::chrono::milliseconds::zero()) {
        throw std::invalid_argument("Health-check timeout must be positive");
    }

    const auto started_at = std::chrono::steady_clock::now();
    const auto finish = [&](bool healthy, std::string detail) {
        return HealthCheckResult{
            node, healthy,
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - started_at),
            std::move(detail)};
    };
    const auto deadline = started_at + timeout;

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(node.port);
    if (inet_pton(AF_INET, node.host.c_str(), &address.sin_addr) != 1) {
        return finish(false, "Invalid IPv4 node address: " + node.host);
    }

    FileDescriptor socket_fd(socket(AF_INET, SOCK_STREAM, 0));
    if (!socket_fd) {
        return finish(false, std::string("Could not create socket: ") +
                                 std::strerror(errno));
    }

    int no_sigpipe = 1;
    if (setsockopt(socket_fd.get(), SOL_SOCKET, SO_NOSIGPIPE, &no_sigpipe,
                   sizeof(no_sigpipe)) == -1) {
        return finish(false, std::string("Could not configure socket: ") +
                                 std::strerror(errno));
    }

    const int flags = fcntl(socket_fd.get(), F_GETFL, 0);
    if (flags == -1 || fcntl(socket_fd.get(), F_SETFL, flags | O_NONBLOCK) == -1) {
        return finish(false, std::string("Could not configure socket: ") +
                                 std::strerror(errno));
    }

    const int connect_result =
        connect(socket_fd.get(), reinterpret_cast<sockaddr*>(&address),
                sizeof(address));
    if (connect_result == -1 && errno != EINPROGRESS) {
        return finish(false, std::string("Could not connect: ") +
                                 std::strerror(errno));
    }
    if (connect_result == -1) {
        std::string error;
        if (!wait_for_socket(socket_fd.get(), POLLOUT, deadline, error)) {
            return finish(false, std::move(error));
        }
        int socket_error = 0;
        socklen_t error_size = sizeof(socket_error);
        if (getsockopt(socket_fd.get(), SOL_SOCKET, SO_ERROR, &socket_error,
                       &error_size) == -1) {
            return finish(false, std::string("Could not inspect connection: ") +
                                     std::strerror(errno));
        }
        if (socket_error != 0) {
            return finish(false, std::string("Could not connect: ") +
                                     std::strerror(socket_error));
        }
    }

    std::string request;
    append_frame_size(request, static_cast<std::uint32_t>(health_request.size()));
    request.append(health_request);
    std::string error;
    if (!send_all(socket_fd.get(), request, deadline, error)) {
        return finish(false, std::move(error));
    }

    char prefix[frame_prefix_size];
    if (!receive_exact(socket_fd.get(), prefix, sizeof(prefix), deadline, error)) {
        return finish(false, std::move(error));
    }
    const std::uint32_t response_size = decode_frame_size(prefix);
    if (response_size > maximum_frame_size - frame_prefix_size) {
        return finish(false, "Node health response exceeds the maximum frame size");
    }

    std::string response(response_size, '\0');
    if (!receive_exact(socket_fd.get(), response.data(), response.size(), deadline,
                       error)) {
        return finish(false, std::move(error));
    }
    if (response != healthy_response) {
        return finish(false, "Unexpected health response: " + response);
    }
    return finish(true, "healthy");
}

std::chrono::steady_clock::time_point next_health_check_at(
    std::chrono::steady_clock::time_point cycle_started,
    std::chrono::steady_clock::time_point cycle_completed,
    std::chrono::seconds interval) {
    if (interval <= std::chrono::seconds::zero()) {
        throw std::invalid_argument("Health-monitor interval must be positive");
    }

    const auto scheduled = cycle_started + interval;
    return cycle_completed > scheduled ? cycle_completed + interval : scheduled;
}

}  // namespace quorumkv
