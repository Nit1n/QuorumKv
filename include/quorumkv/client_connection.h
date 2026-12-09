#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>

namespace quorumkv {

class RequestHandler;

class ClientConnection {
public:
    ClientConnection(std::size_t max_pending_output,
                     std::chrono::seconds request_timeout);
    ~ClientConnection();

    ClientConnection(const ClientConnection&) = delete;
    ClientConnection& operator=(const ClientConnection&) = delete;

    void accept_connections(int queue_fd, int server_fd);
    void begin_drain(int queue_fd);
    bool drained() const;
    void stop(int queue_fd);
    void expire_stalled_connections(int queue_fd);
    bool handles_event(int fd) const;
    void handle_event(int queue_fd, int fd, int16_t filter, uint16_t flags,
                      intptr_t data, RequestHandler& request_handler);
    std::optional<std::chrono::steady_clock::time_point> next_request_deadline() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace quorumkv
