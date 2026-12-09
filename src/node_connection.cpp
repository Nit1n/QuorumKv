#include "quorumkv/node_connection.h"
#include "quorumkv/file_descriptor.h"
#include "quorumkv/internal_rpc_transport.h"
#include "quorumkv/logging.h"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <poll.h>
#include <random>
#include <sys/event.h>
#include <sys/socket.h>
#include <string>
#include <string_view>
#include <utility>

namespace quorumkv {
namespace {

constexpr auto initial_retry_delay = std::chrono::milliseconds(500);
constexpr auto maximum_retry_delay = std::chrono::seconds(30);
constexpr std::size_t maximum_rpc_frame_size = 64 * 1024;
constexpr std::size_t frame_prefix_size = sizeof(std::uint32_t);

struct Peer {
    /* Initializes a peer's endpoint data before its outbound socket is created. */
    Peer(const Node& configured_node, const sockaddr_in& peer_address)
        : node(configured_node),
          address(peer_address),
          retry_at(std::chrono::steady_clock::now()) {}

    Node node;
    sockaddr_in address{};
    FileDescriptor fd{-1};
    bool connecting = false;
    bool connected = false;
    bool retry_window_expired = false;
    std::chrono::milliseconds retry_delay = initial_retry_delay;
    std::chrono::steady_clock::time_point retry_at{};
    std::optional<std::chrono::steady_clock::time_point> retry_deadline;
    std::optional<std::chrono::steady_clock::time_point> rpc_deadline;
    std::optional<std::uint64_t> pending_request_id;
    std::optional<rpc::RpcRequest::RpcCase> pending_rpc_case;
};

void clear_pending_rpc(Peer& peer) {
    peer.rpc_deadline.reset();
    peer.pending_request_id.reset();
    peer.pending_rpc_case.reset();
}

bool response_matches_request(rpc::RpcRequest::RpcCase request_case,
                              rpc::RpcResponse::RpcCase response_case) {
    switch (request_case) {
        case rpc::RpcRequest::kAppendEntries:
            return response_case == rpc::RpcResponse::kAppendEntries;
        case rpc::RpcRequest::kRequestVote:
            return response_case == rpc::RpcResponse::kRequestVote;
        case rpc::RpcRequest::kHeartbeat:
            return response_case == rpc::RpcResponse::kHeartbeat;
        case rpc::RpcRequest::RPC_NOT_SET:
            return false;
    }
    return false;
}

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

/*
* Blocks the calling thread in poll() until the socket is ready for the
* requested operation or the absolute deadline expires, avoiding busy-waiting.
*/
bool wait_for_socket(int fd, short events,
                    std::chrono::steady_clock::time_point deadline,
                    std::string& error) {
    while (true) {
        const auto remaining = deadline - std::chrono::steady_clock::now();
        if (remaining <= std::chrono::steady_clock::duration::zero()) {
            error = "Timed out waiting for peer socket";
            return false;
        }

        const auto remaining_ms =
            std::chrono::ceil<std::chrono::milliseconds>(remaining).count();
        pollfd descriptor{fd, events, 0};
        const int result = poll(&descriptor, 1, static_cast<int>(remaining_ms));
        if (result > 0) {
            if ((descriptor.revents & events) != 0) {
                return true;
            }
            if ((descriptor.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
                int socket_error = 0;
                socklen_t error_size = sizeof(socket_error);
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &socket_error, &error_size) == 0 &&
                    socket_error != 0) {
                    error = std::string("Peer socket failed: ") +
                            std::strerror(socket_error);
                } else {
                    error = "Peer socket closed while waiting for data";
                }
                return false;
            }
            continue;
        }
        if (result == 0) {
            error = "Timed out waiting for peer socket";
            return false;
        }
        if (errno == EINTR) {
            continue;
        }
        error = std::string("Could not poll peer socket: ") + std::strerror(errno);
        return false;
    }
}

bool send_all(int fd, std::string_view bytes,
              std::chrono::steady_clock::time_point deadline, std::string& error) {
    std::size_t offset = 0;
    while (offset < bytes.size()) {
        if (!wait_for_socket(fd, POLLOUT, deadline, error)) {
            return false;
        }
        const ssize_t sent = send(fd, bytes.data() + offset, bytes.size() - offset, 0);
        if (sent > 0) {
            offset += static_cast<std::size_t>(sent);
            continue;
        }
        if (sent == -1 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
            continue;
        }
        error = sent == 0 ? "Peer socket closed while sending"
                          : std::string("Could not send RPC request: ") +
                                std::strerror(errno);
        return false;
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
            continue;
        }
        if (received == -1 &&
            (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
            continue;
        }
        error = received == 0 ? "Peer closed the connection before the response arrived"
                              : std::string("Could not receive RPC response: ") +
                                    std::strerror(errno);
        return false;
    }
    return true;
}

std::optional<std::string> read_rpc_payload(
    int fd, std::chrono::steady_clock::time_point deadline, std::string& payload) {
    char prefix[frame_prefix_size];
    std::string error;
    if (!receive_exact(fd, prefix, sizeof(prefix), deadline, error)) {
        return error;
    }

    const std::uint32_t frame_size = decode_frame_size(prefix);
    if (frame_size > maximum_rpc_frame_size - frame_prefix_size) {
        return "Peer response exceeds the maximum RPC frame size";
    }

    payload.resize(frame_size);
    if (!receive_exact(fd, payload.data(), payload.size(), deadline, error)) {
        return error;
    }
    if (payload.size() < internal_rpc_marker.size() ||
        std::string_view(payload).substr(0, internal_rpc_marker.size()) !=
            internal_rpc_marker) {
        return "Peer response does not contain the internal RPC marker";
    }
    payload.erase(0, internal_rpc_marker.size());
    return std::nullopt;
}

/*
 * Schedules the next attempt using equal jitter: choose between half the
 * current exponential delay and its full value, then double the next delay
 * up to the configured cap. This reduces synchronized retries across nodes.
 */
void schedule_retry(Peer& peer, std::mt19937& random_engine) {
    const auto maximum_delay = std::min(
        peer.retry_delay,
        std::chrono::duration_cast<std::chrono::milliseconds>(maximum_retry_delay));
    const auto minimum_delay = maximum_delay / 2;
    std::uniform_int_distribution<std::int64_t> delay_distribution(
        minimum_delay.count(), maximum_delay.count());
    const auto jittered_delay =
        std::chrono::milliseconds(delay_distribution(random_engine));
    peer.retry_at = std::chrono::steady_clock::now() + jittered_delay;
    log(LogLevel::Info, "node_connection", "retry_scheduled",
        "Retry scheduled for peer ", peer.node.name, " in ",
        jittered_delay.count(), " ms");
    peer.retry_delay = std::min(
        peer.retry_delay * 2,
        std::chrono::duration_cast<std::chrono::milliseconds>(maximum_retry_delay));
}

/*
 * Sets O_NONBLOCK on a socket so reads, writes, connection requests (connect),
 * and—when applied to a listening socket—accepting connections (accept) return
 * without waiting. Operations that cannot proceed immediately report that
 * condition to the caller, allowing the event loop to handle other work.
 */
bool set_nonblocking(int fd) {
    const int flags = fcntl(fd, F_GETFL, 0);
    return flags != -1 && fcntl(fd, F_SETFL, flags | O_NONBLOCK) != -1;
}

/* Adds or updates a socket readiness filter in the server's kqueue. */
bool change_filter(int queue_fd, int fd, int16_t filter, uint16_t flags) {
    struct kevent change;
    EV_SET(&change, static_cast<uintptr_t>(fd), filter, flags, 0, 0, nullptr);
    return kevent(queue_fd, &change, 1, nullptr, 0, nullptr) != -1;
}

/* Removes a socket readiness filter, treating an already-removed filter as success. */
bool delete_filter(int queue_fd, int fd, int16_t filter) {
    if (change_filter(queue_fd, fd, filter, EV_DELETE)) {
        return true;
    }
    if (errno == ENOENT) {
        return true;
    }
    log_system_error(LogLevel::Error, "node_connection", "filter_delete_failed",
                     "kevent");
    return false;
}

/*
 * Stops retrying a peer when its total retry window expires. If a nonblocking
 * connect is pending, remove its write filter and close that attempt as well.
 */
void expire_retry_window(int queue_fd, Peer& peer) {
    if (peer.connecting) {
        if (!delete_filter(queue_fd, peer.fd.get(), EVFILT_WRITE)) {
            log(LogLevel::Warning, "node_connection", "pending_connect_cleanup_failed",
                "Could not remove pending connection event for peer ",
                peer.node.name, "; closing its socket");
        }
        peer.fd = FileDescriptor(-1);
        peer.connecting = false;
    }

    peer.retry_window_expired = true;
    log(LogLevel::Warning, "node_connection", "retry_window_expired",
        "Stopped retrying peer ", peer.node.name,
        ": connection retry window expired");
}

/*
 * Starts a fresh retry window after an established peer connection fails during
 * RPC I/O, then schedules its first reconnect attempt.
 */
void restart_retry_window(Peer& peer, std::chrono::milliseconds retry_window,
                          std::mt19937& random_engine) {
    peer.connected = false;
    peer.retry_window_expired = false;
    if (retry_window == std::chrono::milliseconds::max()) {
        peer.retry_deadline.reset();
    } else {
        peer.retry_deadline = std::chrono::steady_clock::now() + retry_window;
    }
    peer.retry_delay = initial_retry_delay;
    schedule_retry(peer, random_engine);
}

bool monitor_peer_disconnect(int queue_fd, Peer& peer) {
    if (change_filter(queue_fd, peer.fd.get(), EVFILT_READ,
                      EV_ADD | EV_ENABLE | EV_CLEAR)) {
        return true;
    }
    const int error_number = errno;
    log_system_error(LogLevel::Error, "node_connection",
                     "peer_disconnect_monitor_failed",
                     "Could not monitor peer connection to " + peer.node.name +
                         " (will retry): kevent",
                     error_number);
    return false;
}

void mark_peer_connected(int queue_fd, Peer& peer,
                         std::mt19937& random_engine) {
    if (!monitor_peer_disconnect(queue_fd, peer)) {
        peer.fd = FileDescriptor(-1);
        peer.connected = false;
        schedule_retry(peer, random_engine);
        return;
    }
    peer.connected = true;
    peer.retry_deadline.reset();
    peer.retry_delay = initial_retry_delay;
    log(LogLevel::Info, "node_connection", "peer_connected", "Connected to peer ",
        peer.node.name, " at ", peer.node.host, ':', peer.node.port);
}

void schedule_reconnect_or_stop(Peer& peer, bool reconnecting,
                                std::chrono::milliseconds retry_window,
                                std::mt19937& random_engine) {
    if (reconnecting) {
        restart_retry_window(peer, retry_window, random_engine);
        return;
    }

    peer.connected = false;
    peer.retry_window_expired = true;
    peer.retry_deadline.reset();
    peer.retry_at = std::chrono::steady_clock::time_point::max();
    peer.retry_delay = initial_retry_delay;
}

}  // namespace

struct NodeConnection::Impl {
    explicit Impl(std::chrono::milliseconds retry_window_duration)
        : retry_window(retry_window_duration) {}

    std::vector<Peer> peers;
    std::chrono::milliseconds retry_window;
    bool reconnecting = true;
    /* Per-manager RNG supplies independent jitter for peer retry deadlines. */
    std::mt19937 random_engine{std::random_device{}()};
};

/*
 * Creates a connection manager whose peer attempts stop after retry_window
 * unless a connection is established first.
 */
NodeConnection::NodeConnection(std::chrono::milliseconds retry_window)
    : impl_(std::make_unique<Impl>(retry_window)) {}

/* Releases the manager state and closes any peer sockets it still owns. */
NodeConnection::~NodeConnection() = default;

/*
 * Builds the outbound peer list from cluster configuration, excluding the local
 * node and validating that each peer host is a numeric IPv4 address.
 */
bool NodeConnection::configure(const Node& local_node, const std::vector<Node>& nodes) {
    auto configured = std::make_unique<Impl>(impl_->retry_window);
    for (const Node& peer : nodes) {
        if (peer.id == local_node.id) {
            continue;
        }

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(peer.port);
        if (inet_pton(AF_INET, peer.host.c_str(), &address.sin_addr) != 1) {
            log(LogLevel::Error, "node_connection", "invalid_peer_address",
                "Invalid IPv4 peer address for ", peer.name, ": ", peer.host);
            return false;
        }
        configured->peers.emplace_back(peer, address);
    }
    impl_ = std::move(configured);
    return true;
}

/*
 * For each configured peer that has neither an established nor an in-progress
 * connection, starts an attempt once its retry time is due. The connection is
 * nonblocking: an immediate success is retained, while EINPROGRESS registers
 * a write event on queue_fd so handle_event() can check the result later.
 * queue_fd is the server's kqueue descriptor used to monitor socket readiness.
 * Setup and connection failures are logged and retried with capped exponential
 * backoff and jitter until that peer's retry window expires. Expiration stops
 * attempts for that peer without stopping the server event loop.
 */
void NodeConnection::connect_due_nodes(int queue_fd) {
    if (!impl_ || !impl_->reconnecting) {
        return;
    }

    for (Peer& peer : impl_->peers) {
        if (peer.connected || peer.retry_window_expired) {
            continue;
        }

        const auto now = std::chrono::steady_clock::now();
        if (peer.retry_deadline && now >= *peer.retry_deadline) {
            expire_retry_window(queue_fd, peer);
            continue;
        }
        if (peer.fd || now < peer.retry_at) {
            continue;
        }
        if (!peer.retry_deadline &&
            impl_->retry_window != std::chrono::milliseconds::max()) {
            peer.retry_deadline = now + impl_->retry_window;
        }

        FileDescriptor peer_fd(socket(AF_INET, SOCK_STREAM, 0));
        if (!peer_fd) {
            const int error_number = errno;
            log_system_error(LogLevel::Error, "node_connection",
                             "peer_socket_create_failed",
                             "Could not create connection to peer " +
                                 peer.node.name + ": socket",
                             error_number);
            schedule_retry(peer, impl_->random_engine);
            continue;
        }
        if (!set_nonblocking(peer_fd.get())) {
            const int error_number = errno;
            log_system_error(LogLevel::Error, "node_connection",
                             "peer_socket_configure_failed",
                             "Could not configure connection to peer " +
                                 peer.node.name + ": fcntl",
                             error_number);
            schedule_retry(peer, impl_->random_engine);
            continue;
        }
        // A nonblocking connect can fail immediately or report that it is still in progress.
        if (connect(peer_fd.get(), reinterpret_cast<sockaddr*>(&peer.address),
                    sizeof(peer.address)) == -1) {
            // EINPROGRESS means the OS is attempting the connection asynchronously.
            if (errno == EINPROGRESS) {
                // Watch for writability; it signals completion, and SO_ERROR tells us
                // whether the connection actually succeeded.
                if (!change_filter(queue_fd, peer_fd.get(), EVFILT_WRITE,
                                   EV_ADD | EV_ENABLE)) {
                    const int error_number = errno;
                    log_system_error(LogLevel::Error, "node_connection",
                                     "peer_connect_monitor_failed",
                                     "Could not monitor connection to peer " +
                                         peer.node.name + " (will retry): kevent",
                                     error_number);
                    schedule_retry(peer, impl_->random_engine);
                    continue;
                }
                peer.fd = std::move(peer_fd);
                peer.connecting = true;
                continue;
            }

            const int error_number = errno;
            log_system_error(LogLevel::Warning, "node_connection",
                             "peer_connect_failed",
                             "Could not connect to peer " + peer.node.name + " at " +
                                 peer.node.host + ':' + std::to_string(peer.node.port) +
                                 " (will retry): connect",
                             error_number);
            schedule_retry(peer, impl_->random_engine);
            continue;
        }

        peer.fd = std::move(peer_fd);
        mark_peer_connected(queue_fd, peer, impl_->random_engine);
    }
}

/*
 * Prevents new peer connection attempts and closes any connection still in
 * progress while preserving established sockets for in-flight work.
 */
void NodeConnection::stop_reconnecting(int queue_fd) {
    if (!impl_) {
        return;
    }

    impl_->reconnecting = false;
    for (Peer& peer : impl_->peers) {
        if (peer.connecting) {
            if (!delete_filter(queue_fd, peer.fd.get(), EVFILT_WRITE)) {
                log(LogLevel::Warning, "node_connection",
                    "pending_connect_cleanup_failed",
                    "Could not remove pending connection event for peer ",
                    peer.node.name, "; closing its socket");
            }
            peer.fd = FileDescriptor(-1);
            peer.connecting = false;
            peer.retry_window_expired = true;
            peer.retry_deadline.reset();
        } else if (!peer.connected) {
            peer.retry_window_expired = true;
            peer.retry_deadline.reset();
        }
    }
}

/* Stops peer management and releases every outbound peer socket. */
void NodeConnection::stop(int queue_fd) {
    if (!impl_) {
        return;
    }
    stop_reconnecting(queue_fd);
    for (Peer& peer : impl_->peers) {
        peer.fd = FileDescriptor(-1);
        peer.connecting = false;
        peer.connected = false;
        peer.retry_window_expired = true;
        peer.retry_deadline.reset();
        clear_pending_rpc(peer);
    }
}

/* Lets the server distinguish pending peer-connect events from client events. */
bool NodeConnection::handles_event(int fd) const {
    if (!impl_) {
        return false;
    }
    for (const Peer& peer : impl_->peers) {
        if ((peer.connecting || peer.connected) && peer.fd.get() == fd) {
            return true;
        }
    }
    return false;
}

/*
 * Completes an asynchronous peer connection after kqueue reports its socket
 * writable, removes its temporary write filter, and schedules failures using
 * capped exponential backoff. A result arriving after the peer's retry window
 * expires is discarded. Returns false only if filter removal fails or no
 * matching pending peer is found.
 */
bool NodeConnection::handle_event(int queue_fd, int fd, bool read_event,
                                  std::uint16_t event_flags) {
    if (!impl_) {
        return false;
    }
    for (Peer& peer : impl_->peers) {
        if (peer.connected && peer.fd.get() == fd && read_event) {
            if ((event_flags & EV_EOF) == 0) {
                return true;
            }

            log(LogLevel::Warning, "node_connection", "peer_connection_lost",
                "Lost connection to peer ", peer.node.name, " at ",
                peer.node.host, ':', peer.node.port, " (will retry)");
            if (!delete_filter(queue_fd, fd, EVFILT_READ)) {
                return false;
            }
            peer.fd = FileDescriptor(-1);
            schedule_reconnect_or_stop(peer, impl_->reconnecting,
                                       impl_->retry_window, impl_->random_engine);
            return true;
        }
        if (!peer.connecting || peer.fd.get() != fd) {
            continue;
        }

        int socket_error = 0;
        socklen_t error_size = sizeof(socket_error);
        if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &socket_error, &error_size) == -1) {
            socket_error = errno;
        }
        if (!delete_filter(queue_fd, fd, EVFILT_WRITE)) {
            return false;
        }

        peer.connecting = false;
        if (peer.retry_deadline &&
            std::chrono::steady_clock::now() >= *peer.retry_deadline) {
            peer.fd = FileDescriptor(-1);
            expire_retry_window(queue_fd, peer);
            return true;
        }
        if (socket_error == 0) {
            mark_peer_connected(queue_fd, peer, impl_->random_engine);
        } else {
            errno = socket_error;
            log_system_error(LogLevel::Warning, "node_connection",
                             "peer_connect_failed",
                             "Could not connect to peer " + peer.node.name + " at " +
                                 peer.node.host + ':' + std::to_string(peer.node.port) +
                                 " (will retry): connect",
                             socket_error);
            peer.fd = FileDescriptor(-1);
            if (impl_->reconnecting) {
                schedule_retry(peer, impl_->random_engine);
            } else {
                peer.retry_window_expired = true;
            }
        }
        return true;
    }
    return false;
}

/*
 * Returns the earliest retry deadline so the server can wake its event loop
 * when an unavailable peer is ready for another connection attempt.
 */
std::optional<std::chrono::steady_clock::time_point> NodeConnection::next_retry_at() const {
    if (!impl_) {
        return std::nullopt;
    }

    std::optional<std::chrono::steady_clock::time_point> earliest;
    for (const Peer& peer : impl_->peers) {
        if (peer.connected || peer.retry_window_expired) {
            continue;
        }

        auto peer_wakeup = peer.retry_deadline.value_or(peer.retry_at);
        if (!peer.fd && peer.retry_at < peer_wakeup) {
            peer_wakeup = peer.retry_at;
        }
        if (!earliest || peer_wakeup < *earliest) {
            earliest = peer_wakeup;
        }
    }
    return earliest;
}

std::optional<std::string> NodeConnection::send_request(
    std::uint32_t peer_id, const rpc::RpcRequest& request,
    std::chrono::milliseconds timeout) {
    if (!impl_) {
        return "Peer connections are not configured";
    }

    auto peer = std::find_if(impl_->peers.begin(), impl_->peers.end(),
                             [peer_id](const Peer& candidate) {
                                 return candidate.node.id == peer_id;
                             });
    if (peer == impl_->peers.end()) {
        return "Unknown peer ID";
    }
    if (!peer->fd || peer->connecting) {
        return "Peer is not connected";
    }
    if (peer->pending_request_id) {
        return "Peer already has an outstanding RPC request";
    }
    if (request.request_id() == 0) {
        return "RPC request ID must be nonzero";
    }

    switch (request.rpc_case()) {
        case rpc::RpcRequest::kAppendEntries:
            if (request.append_entries().leader_id() == 0) {
                return "AppendEntries leader ID must be nonzero";
            }
            break;
        case rpc::RpcRequest::kRequestVote:
            if (request.request_vote().candidate_id() == 0) {
                return "RequestVote candidate ID must be nonzero";
            }
            break;
        case rpc::RpcRequest::kHeartbeat:
            if (request.heartbeat().leader_id() == 0) {
                return "Heartbeat leader ID must be nonzero";
            }
            break;
        case rpc::RpcRequest::RPC_NOT_SET:
            return "RPC request type is not set";
    }

    std::string serialized_request;
    if (!request.SerializeToString(&serialized_request)) {
        return "Could not serialize RPC request";
    }

    std::string payload(internal_rpc_marker);
    payload.append(serialized_request);
    if (payload.size() > maximum_rpc_frame_size - frame_prefix_size) {
        return "RPC request exceeds the maximum frame size";
    }

    std::string frame;
    frame.reserve(frame_prefix_size + payload.size());
    append_frame_size(frame, static_cast<std::uint32_t>(payload.size()));
    frame.append(payload);

    std::string error;
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    if (!send_all(peer->fd.get(), frame, deadline, error)) {
        peer->fd = FileDescriptor(-1);
        peer->connecting = false;
        clear_pending_rpc(*peer);
        schedule_reconnect_or_stop(*peer, impl_->reconnecting, impl_->retry_window,
                                   impl_->random_engine);
        return error;
    }

    peer->rpc_deadline = deadline;
    peer->pending_request_id = request.request_id();
    peer->pending_rpc_case = request.rpc_case();
    return std::nullopt;
}

std::variant<rpc::RpcResponse, std::string> NodeConnection::receive_response(
    std::uint32_t peer_id, std::chrono::milliseconds timeout) {
    if (!impl_) {
        return std::string("Peer connections are not configured");
    }

    auto peer = std::find_if(impl_->peers.begin(), impl_->peers.end(),
                             [peer_id](const Peer& candidate) {
                                 return candidate.node.id == peer_id;
                             });
    if (peer == impl_->peers.end()) {
        return std::string("Unknown peer ID");
    }
    if (!peer->fd || peer->connecting) {
        return std::string("Peer is not connected");
    }
    if (!peer->pending_request_id) {
        return std::string("Peer has no outstanding RPC request");
    }
    if (!peer->rpc_deadline) {
        peer->fd = FileDescriptor(-1);
        peer->connecting = false;
        clear_pending_rpc(*peer);
        schedule_reconnect_or_stop(*peer, impl_->reconnecting, impl_->retry_window,
                                   impl_->random_engine);
        return std::string("Outstanding RPC has no deadline");
    }

    std::string payload;
    std::string error;
    const auto response_deadline = std::chrono::steady_clock::now() + timeout;
    const auto deadline = std::min(*peer->rpc_deadline, response_deadline);
    if (const auto payload_error =
            read_rpc_payload(peer->fd.get(), deadline, payload)) {
        error = *payload_error;
    } else {
        rpc::RpcResponse response;
        if (!response.ParseFromString(payload)) {
            error = "Malformed Protobuf RPC response";
        } else if (response.request_id() != *peer->pending_request_id) {
            error = "RPC response request ID does not match the outstanding request";
        } else if (response.error().empty() &&
                   response.rpc_case() == rpc::RpcResponse::RPC_NOT_SET) {
            error = "RPC response does not contain a result";
        } else if (!response.error().empty() &&
                   response.rpc_case() != rpc::RpcResponse::RPC_NOT_SET) {
            error = "RPC response cannot contain both a result and an error";
        } else if (response.error().empty() &&
                   (!peer->pending_rpc_case ||
                    !response_matches_request(*peer->pending_rpc_case,
                                              response.rpc_case()))) {
            error = "RPC response type does not match the outstanding request";
        } else {
            clear_pending_rpc(*peer);
            return response;
        }
    }

    peer->fd = FileDescriptor(-1);
    peer->connecting = false;
    clear_pending_rpc(*peer);
    schedule_reconnect_or_stop(*peer, impl_->reconnecting, impl_->retry_window,
                               impl_->random_engine);
    return error;
}

}  // namespace quorumkv
