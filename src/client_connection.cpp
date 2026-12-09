#include "quorumkv/client_connection.h"

#include "quorumkv/file_descriptor.h"
#include "quorumkv/logging.h"
#include "quorumkv/request_handler.h"

#include <algorithm>
#include <cerrno>
#include <fcntl.h>
#include <map>
#include <string>
#include <string_view>
#include <sys/event.h>
#include <sys/socket.h>
#include <unistd.h>
#include <utility>

namespace quorumkv {
namespace {

struct Client {
    /* Takes ownership of an accepted socket and initializes its per-client state. */
    explicit Client(FileDescriptor descriptor) : fd(std::move(descriptor)) {}

    FileDescriptor fd;
    std::string input_buffer;
    std::string pending_output;
    std::size_t output_offset = 0;
    bool read_enabled = true;
    bool read_registered = true;
    bool write_enabled = false;
    bool peer_closed = false;
    std::optional<std::chrono::steady_clock::time_point> request_deadline;
};

/* Decodes the four-byte big-endian payload length at the start of a frame. */
std::uint32_t decode_frame_size(const char* prefix) {
    const auto* bytes = reinterpret_cast<const unsigned char*>(prefix);
    return (static_cast<std::uint32_t>(bytes[0]) << 24) |
           (static_cast<std::uint32_t>(bytes[1]) << 16) |
           (static_cast<std::uint32_t>(bytes[2]) << 8) |
           static_cast<std::uint32_t>(bytes[3]);
}

/* Appends a four-byte big-endian payload length before a response payload. */
void append_frame_size(std::string& output, std::uint32_t size) {
    output.push_back(static_cast<char>((size >> 24) & 0xff));
    output.push_back(static_cast<char>((size >> 16) & 0xff));
    output.push_back(static_cast<char>((size >> 8) & 0xff));
    output.push_back(static_cast<char>(size & 0xff));
}

/* Enables nonblocking socket I/O so client operations cannot stall the event loop. */
bool set_nonblocking(int fd) {
    const int flags = fcntl(fd, F_GETFL, 0);
    return flags != -1 && fcntl(fd, F_SETFL, flags | O_NONBLOCK) != -1;
}

/* Adds or updates a client socket readiness filter in the server's kqueue. */
bool change_filter(int queue_fd, int fd, int16_t filter, uint16_t flags) {
    struct kevent change;
    EV_SET(&change, static_cast<uintptr_t>(fd), filter, flags, 0, 0, nullptr);
    return kevent(queue_fd, &change, 1, nullptr, 0, nullptr) != -1;
}

/* Removes a readiness filter, accepting an already-removed filter as success. */
bool delete_filter(int queue_fd, int fd, int16_t filter) {
    if (change_filter(queue_fd, fd, filter, EV_DELETE)) {
        return true;
    }
    if (errno == ENOENT) {
        return true;
    }
    log_system_error(LogLevel::Error, "client_connection", "filter_delete_failed",
                     "kevent");
    return false;
}

/* Unregisters all active kqueue filters before a client socket is closed. */
void unregister_client(int queue_fd, int fd, Client& client) {
    if (client.read_registered) {
        delete_filter(queue_fd, fd, EVFILT_READ);
        client.read_registered = false;
        client.read_enabled = false;
    }
    if (client.write_enabled) {
        delete_filter(queue_fd, fd, EVFILT_WRITE);
        client.write_enabled = false;
    }
}

/*
 * Processes one complete buffered request when no prior response is pending,
 * then encodes and queues its length-prefixed response.
 */
bool queue_complete_frames(Client& client, RequestHandler& request_handler,
                           std::size_t max_frame_size) {
    constexpr std::size_t length_prefix_size = sizeof(std::uint32_t);
    if (client.pending_output.size() > client.output_offset) {
        return true;
    }

    if (client.input_buffer.size() >= length_prefix_size) {
        const std::uint32_t payload_size = decode_frame_size(client.input_buffer.data());
        if (payload_size > max_frame_size - length_prefix_size) {
            log(LogLevel::Warning, "client_connection", "request_frame_too_large",
                "Client sent a frame exceeding the maximum size");
            return false;
        }

        const std::size_t frame_size = length_prefix_size + payload_size;
        if (client.input_buffer.size() < frame_size) {
            return true;
        }

        const std::string_view payload(client.input_buffer.data() + length_prefix_size,
                                       payload_size);
        const std::string response_payload = request_handler.handle(payload);
        if (response_payload.size() > max_frame_size - length_prefix_size) {
            log(LogLevel::Error, "client_connection", "response_frame_too_large",
                "Server response exceeds the maximum frame size");
            return false;
        }

        const auto response_size = static_cast<std::uint32_t>(response_payload.size());
        append_frame_size(client.pending_output, response_size);
        client.pending_output.append(response_payload);
        client.input_buffer.erase(0, frame_size);
    }
    return true;
}

/* Checks whether buffered input ends with a partial frame or length prefix. */
bool has_incomplete_frame(const Client& client, std::size_t max_frame_size) {
    constexpr std::size_t length_prefix_size = sizeof(std::uint32_t);
    std::size_t parsed_bytes = 0;
    while (client.input_buffer.size() - parsed_bytes >= length_prefix_size) {
        const std::uint32_t payload_size =
            decode_frame_size(client.input_buffer.data() + parsed_bytes);
        if (payload_size > max_frame_size - length_prefix_size) {
            return true;
        }

        const std::size_t frame_size = length_prefix_size + payload_size;
        if (client.input_buffer.size() - parsed_bytes < frame_size) {
            return true;
        }
        parsed_bytes += frame_size;
    }
    return parsed_bytes != client.input_buffer.size();
}

/*
 * On disconnect, preserves complete frames for processing and discards any
 * incomplete trailing frame; rejects an invalid oversized frame.
 */
bool discard_incomplete_tail(Client& client, std::size_t max_frame_size) {
    constexpr std::size_t length_prefix_size = sizeof(std::uint32_t);
    std::size_t complete_bytes = 0;
    while (client.input_buffer.size() - complete_bytes >= length_prefix_size) {
        const std::uint32_t payload_size =
            decode_frame_size(client.input_buffer.data() + complete_bytes);
        if (payload_size > max_frame_size - length_prefix_size) {
            log(LogLevel::Warning, "client_connection", "request_frame_too_large",
                "Client sent a frame exceeding the maximum size");
            return false;
        }

        const std::size_t frame_size = length_prefix_size + payload_size;
        if (client.input_buffer.size() - complete_bytes < frame_size) {
            break;
        }
        complete_bytes += frame_size;
    }

    if (complete_bytes < client.input_buffer.size()) {
        log(LogLevel::Warning, "client_connection", "incomplete_frame_discarded",
            "Discarding incomplete client frame");
        client.input_buffer.erase(complete_bytes);
    }
    return true;
}

/* Makes an accepted socket nonblocking, registers it for reads, and stores it. */
bool register_client(int queue_fd, FileDescriptor client_fd,
                     std::map<int, Client>& clients) {
    if (!set_nonblocking(client_fd.get())) {
        log_system_error(LogLevel::Error, "client_connection",
                         "client_nonblocking_failed", "fcntl");
        return false;
    }
    if (!change_filter(queue_fd, client_fd.get(), EVFILT_READ, EV_ADD | EV_ENABLE)) {
        log_system_error(LogLevel::Error, "client_connection",
                         "client_read_registration_failed", "kevent");
        return false;
    }

    const int client_key = client_fd.get();
    clients.emplace(client_key, Client(std::move(client_fd)));
    return true;
}

/* Accepts all currently queued clients until accept would block or fails. */
void accept_clients(int queue_fd, int server_fd, std::map<int, Client>& clients) {
    while (true) {
        // accept() returns the client socket created by the OS; FileDescriptor wraps it to manage its lifetime.
        FileDescriptor client_fd(accept(server_fd, nullptr, nullptr));
        if (!client_fd) {
            if (errno == EINTR) {
                continue;
            }
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                log_system_error(LogLevel::Error, "client_connection",
                                 "client_accept_failed", "accept");
            }
            return;
        }
        register_client(queue_fd, std::move(client_fd), clients);
    }
}

/*
 * Drains available request bytes, processes complete frames, maintains the
 * incomplete-frame deadline, and enables/disables read and write filters as
 * the client's bounded input and output buffers require.
 */
bool handle_read_event(int queue_fd, int fd, Client& client,
                       RequestHandler& request_handler,
                       std::size_t max_pending_output,
                       std::chrono::seconds request_timeout) {
    constexpr std::size_t buffer_size = 4096;
    char buffer[buffer_size];

    while (client.input_buffer.size() < max_pending_output &&
           client.pending_output.size() - client.output_offset < max_pending_output) {
        const std::size_t available = max_pending_output - client.input_buffer.size();
        const ssize_t bytes_received =
            recv(fd, buffer, available < sizeof(buffer) ? available : sizeof(buffer), 0);
        if (bytes_received > 0) {
            client.input_buffer.append(buffer, static_cast<std::size_t>(bytes_received));
            if (!queue_complete_frames(client, request_handler, max_pending_output)) {
                return false;
            }
            if (client.input_buffer.empty()) {
                client.request_deadline.reset();
            } else if (has_incomplete_frame(client, max_pending_output)) {
                client.request_deadline =
                    std::chrono::steady_clock::now() + request_timeout;
            } else {
                client.request_deadline.reset();
            }
            continue;
        }
        if (bytes_received == 0) {
            if (!discard_incomplete_tail(client, max_pending_output)) {
                return false;
            }
            client.peer_closed = true;
            client.request_deadline.reset();
            if (client.read_registered && !delete_filter(queue_fd, fd, EVFILT_READ)) {
                return false;
            }
            client.read_enabled = false;
            client.read_registered = false;
            break;
        }
        if (errno == EINTR) {
            continue;
        }
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            log_system_error(LogLevel::Error, "client_connection",
                             "client_receive_failed", "recv");
            return false;
        }
        break;
    }

    if (!client.peer_closed &&
        (client.input_buffer.size() >= max_pending_output ||
         client.pending_output.size() - client.output_offset >= max_pending_output)) {
        if (!change_filter(queue_fd, fd, EVFILT_READ, EV_DISABLE)) {
            log_system_error(LogLevel::Error, "client_connection",
                             "client_read_disable_failed", "kevent");
            return false;
        }
        client.read_enabled = false;
    }

    if (client.pending_output.size() > client.output_offset && !client.write_enabled) {
        if (!change_filter(queue_fd, fd, EVFILT_WRITE, EV_ADD | EV_ENABLE)) {
            log_system_error(LogLevel::Error, "client_connection",
                             "client_write_registration_failed", "kevent");
            return false;
        }
        client.write_enabled = true;
    }
    return true;
}

/*
 * Sends queued response bytes while handling partial writes, then updates
 * kqueue filters and client state so reads can resume when buffer space opens.
 */
bool handle_write_event(int queue_fd, int fd, Client& client,
                        RequestHandler& request_handler,
                        std::size_t max_frame_size) {
    while (client.output_offset < client.pending_output.size()) {
        const ssize_t bytes_sent =
            send(fd, client.pending_output.data() + client.output_offset,
                 client.pending_output.size() - client.output_offset, 0);
        if (bytes_sent > 0) {
            client.output_offset += static_cast<std::size_t>(bytes_sent);
            continue;
        }
        if (bytes_sent == -1 && errno == EINTR) {
            continue;
        }
        if (bytes_sent == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return true;
        }
        if (bytes_sent == -1) {
            log_system_error(LogLevel::Error, "client_connection",
                             "client_send_failed", "send");
        }
        return false;
    }

    client.pending_output.clear();
    client.output_offset = 0;
    if (client.write_enabled) {
        if (!delete_filter(queue_fd, fd, EVFILT_WRITE)) {
            return false;
        }
        client.write_enabled = false;
    }

    if (!queue_complete_frames(client, request_handler, max_frame_size)) {
        return false;
    }
    if (!client.pending_output.empty()) {
        if (!change_filter(queue_fd, fd, EVFILT_WRITE, EV_ADD | EV_ENABLE)) {
            log_system_error(LogLevel::Error, "client_connection",
                             "client_write_registration_failed", "kevent");
            return false;
        }
        client.write_enabled = true;
        return true;
    }

    if (client.peer_closed) {
        if (!client.input_buffer.empty()) {
            log(LogLevel::Warning, "client_connection", "incomplete_frame_disconnect",
                "Client disconnected with an incomplete frame");
        }
        return false;
    }

    if (client.read_enabled && client.input_buffer.size() >= max_frame_size) {
        if (!change_filter(queue_fd, fd, EVFILT_READ, EV_DISABLE)) {
            log_system_error(LogLevel::Error, "client_connection",
                             "client_read_disable_failed", "kevent");
            return false;
        }
        client.read_enabled = false;
    } else if (!client.read_enabled) {
        if (!change_filter(queue_fd, fd, EVFILT_READ, EV_ENABLE)) {
            log_system_error(LogLevel::Error, "client_connection",
                             "client_read_enable_failed", "kevent");
            return false;
        }
        client.read_enabled = true;
    }
    return true;
}

/*
 * Routes one readiness/error notification to the client's read or write path,
 * and unregisters and removes the client if it has closed or become unusable.
 */
void handle_client_event(int queue_fd, int fd, int16_t filter, uint16_t flags,
                         intptr_t data, std::map<int, Client>& clients,
                         RequestHandler& request_handler,
                         std::size_t max_pending_output,
                         std::chrono::seconds request_timeout) {
    auto client_it = clients.find(fd);
    if (client_it == clients.end()) {
        return;
    }

    Client& client = client_it->second;
    bool keep_client = true;
    if (flags & EV_ERROR) {
        errno = static_cast<int>(data);
        log_system_error(LogLevel::Error, "client_connection", "socket_event_failed",
                         "socket event");
        keep_client = false;
    } else if (filter == EVFILT_READ) {
        keep_client = handle_read_event(queue_fd, fd, client, request_handler,
                                        max_pending_output, request_timeout);
    } else if (filter == EVFILT_WRITE) {
        keep_client = handle_write_event(queue_fd, fd, client, request_handler,
                                         max_pending_output);
    }

    if (keep_client && client.peer_closed && client.pending_output.empty() &&
        client.input_buffer.empty()) {
        keep_client = false;
    }
    if (!keep_client) {
        unregister_client(queue_fd, fd, client);
        clients.erase(client_it);
    }
}

}  // namespace

struct ClientConnection::Impl {
    /* Stores buffer/deadline policy and owns all accepted client connection state. */
    Impl(std::size_t max_output, std::chrono::seconds timeout)
        : max_pending_output(max_output), request_timeout(timeout) {}

    std::size_t max_pending_output;
    std::chrono::seconds request_timeout;
    std::map<int, Client> clients;
    bool draining = false;
};

/* Creates a client manager with per-client buffer and incomplete-frame limits. */
ClientConnection::ClientConnection(std::size_t max_pending_output,
                                   std::chrono::seconds request_timeout)
    : impl_(std::make_unique<Impl>(max_pending_output, request_timeout)) {}

/* Releases client state; owned file descriptors close with their Client objects. */
ClientConnection::~ClientConnection() = default;

/* Accepts and registers pending client connections on the listening socket. */
void ClientConnection::accept_connections(int queue_fd, int server_fd) {
    if (!impl_->draining) {
        accept_clients(queue_fd, server_fd, impl_->clients);
    }
}

/*
 * Stops client reads, retains complete buffered requests and queued responses,
 * and discards any incomplete trailing request frame.
 */
void ClientConnection::begin_drain(int queue_fd) {
    impl_->draining = true;
    auto client_it = impl_->clients.begin();
    while (client_it != impl_->clients.end()) {
        Client& client = client_it->second;
        if (!discard_incomplete_tail(client, impl_->max_pending_output)) {
            unregister_client(queue_fd, client_it->first, client);
            client_it = impl_->clients.erase(client_it);
            continue;
        }

        client.peer_closed = true;
        client.request_deadline.reset();
        if (client.read_registered &&
            !delete_filter(queue_fd, client_it->first, EVFILT_READ)) {
            unregister_client(queue_fd, client_it->first, client);
            client_it = impl_->clients.erase(client_it);
            continue;
        }
        client.read_registered = false;
        client.read_enabled = false;
        if (client.pending_output.empty() && client.input_buffer.empty()) {
            unregister_client(queue_fd, client_it->first, client);
            client_it = impl_->clients.erase(client_it);
            continue;
        }
        ++client_it;
    }
}

bool ClientConnection::drained() const {
    return impl_->clients.empty();
}

void ClientConnection::stop(int queue_fd) {
    for (auto& [fd, client] : impl_->clients) {
        unregister_client(queue_fd, fd, client);
    }
    impl_->clients.clear();
}

/* Closes clients whose incomplete-frame inactivity deadlines have expired. */
void ClientConnection::expire_stalled_connections(int queue_fd) {
    const auto now = std::chrono::steady_clock::now();
    auto client_it = impl_->clients.begin();
    while (client_it != impl_->clients.end()) {
        if (client_it->second.request_deadline &&
            *client_it->second.request_deadline <= now) {
            log(LogLevel::Warning, "client_connection", "incomplete_frame_timeout",
                "Closing client with stalled incomplete frame");
            unregister_client(queue_fd, client_it->first, client_it->second);
            client_it = impl_->clients.erase(client_it);
        } else {
            ++client_it;
        }
    }
}

/* Lets the server route a kqueue event to this manager when it owns the socket. */
bool ClientConnection::handles_event(int fd) const {
    return impl_->clients.find(fd) != impl_->clients.end();
}

/* Processes a readiness or error event for the identified client socket. */
void ClientConnection::handle_event(int queue_fd, int fd, int16_t filter,
                                    uint16_t flags, intptr_t data,
                                    RequestHandler& request_handler) {
    if (impl_->draining && filter == EVFILT_READ) {
        return;
    }
    handle_client_event(queue_fd, fd, filter, flags, data, impl_->clients,
                        request_handler, impl_->max_pending_output,
                        impl_->request_timeout);
}

/* Returns the earliest partial-frame deadline so the event loop wakes on time. */
std::optional<std::chrono::steady_clock::time_point>
ClientConnection::next_request_deadline() const {
    std::optional<std::chrono::steady_clock::time_point> earliest;
    for (const auto& [fd, client] : impl_->clients) {
        (void)fd;
        if (client.request_deadline &&
            (!earliest || *client.request_deadline < *earliest)) {
            earliest = client.request_deadline;
        }
    }
    return earliest;
}

}  // namespace quorumkv
