#include "quorumkv/server.h"

#include "quorumkv/client_connection.h"
#include "quorumkv/file_descriptor.h"
#include "quorumkv/logging.h"
#include "quorumkv/node_connection.h"
#include "quorumkv/request_handler.h"
#include "quorumkv/storage.h"

#include <algorithm>
#include <array>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fcntl.h>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>
#include <sys/event.h>
#include <sys/socket.h>
#include <utility>

namespace {

bool set_nonblocking(int fd) {
    const int flags = fcntl(fd, F_GETFL, 0);
    return flags != -1 && fcntl(fd, F_SETFL, flags | O_NONBLOCK) != -1;
}

bool change_filter(int queue_fd, int fd, int16_t filter, uint16_t flags) {
    struct kevent change;
    EV_SET(&change, static_cast<uintptr_t>(fd), filter, flags, 0, 0, nullptr);
    return kevent(queue_fd, &change, 1, nullptr, 0, nullptr) != -1;
}

bool add_signal_filter(int queue_fd, int signal_number) {
    return change_filter(queue_fd, signal_number, EVFILT_SIGNAL,
                         EV_ADD | EV_ENABLE);
}

volatile std::sig_atomic_t shutdown_signal_received = 0;

void handle_shutdown_signal(int) {
    shutdown_signal_received = 1;
}

class SignalHandlerGuard {
public:
    ~SignalHandlerGuard() {
        while (installed_count_ > 0) {
            --installed_count_;
            std::signal(signals_[installed_count_], previous_handlers_[installed_count_]);
        }
    }

    bool install() {
        const std::array<void (*)(int), 3> handlers{
            SIG_IGN, handle_shutdown_signal, handle_shutdown_signal};
        for (std::size_t i = 0; i < signals_.size(); ++i) {
            previous_handlers_[i] = std::signal(signals_[i], handlers[i]);
            if (previous_handlers_[i] == SIG_ERR) {
                quorumkv::log_system_error(quorumkv::LogLevel::Error, "server",
                                           "signal_handler_install_failed", "signal");
                return false;
            }
            ++installed_count_;
        }
        return true;
    }

private:
    const std::array<int, 3> signals_{SIGPIPE, SIGINT, SIGTERM};
    std::array<void (*)(int), 3> previous_handlers_{};
    std::size_t installed_count_ = 0;
};

bool create_listener(quorumkv::FileDescriptor& server_fd, const std::string& host,
                     int port) {
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    if (inet_pton(AF_INET, host.c_str(), &address.sin_addr) != 1) {
        quorumkv::log(quorumkv::LogLevel::Error, "server", "invalid_bind_address",
                      "Invalid IPv4 bind address: ", host);
        return false;
    }

    server_fd = quorumkv::FileDescriptor(socket(AF_INET, SOCK_STREAM, 0));
    if (!server_fd) {
        quorumkv::log_system_error(quorumkv::LogLevel::Error, "server",
                                   "listener_socket_failed", "socket");
        return false;
    }
    if (!set_nonblocking(server_fd.get())) {
        quorumkv::log_system_error(quorumkv::LogLevel::Error, "server",
                                   "listener_nonblocking_failed", "fcntl");
        return false;
    }

    int reuse_address = 1;
    if (setsockopt(server_fd.get(), SOL_SOCKET, SO_REUSEADDR, &reuse_address,
                   sizeof(reuse_address)) == -1) {
        quorumkv::log_system_error(quorumkv::LogLevel::Error, "server",
                                   "listener_option_failed", "setsockopt");
        return false;
    }

    if (bind(server_fd.get(), reinterpret_cast<sockaddr*>(&address), sizeof(address)) == -1) {
        quorumkv::log_system_error(quorumkv::LogLevel::Error, "server",
                                   "listener_bind_failed", "bind");
        return false;
    }
    if (listen(server_fd.get(), SOMAXCONN) == -1) {
        quorumkv::log_system_error(quorumkv::LogLevel::Error, "server",
                                   "listener_listen_failed", "listen");
        return false;
    }
    return true;
}

/*
 * Finds the earliest client request deadline or peer reconnect time and
 * converts it to a relative kqueue wait timeout. Returning no timeout lets the
 * event loop sleep until socket activity; returning the nearest deadline makes
 * it wake to expire stalled requests or start due peer connections promptly.
 */
std::optional<timespec> timeout_until_next_event(
    const quorumkv::ClientConnection& client_connections,
    const quorumkv::NodeConnection& node_connections,
    std::optional<std::chrono::steady_clock::time_point> shutdown_deadline) {
    auto earliest = client_connections.next_request_deadline();
    const auto peer_retry = node_connections.next_retry_at();
    if (peer_retry && (!earliest || *peer_retry < *earliest)) {
        earliest = peer_retry;
    }
    if (shutdown_deadline && (!earliest || *shutdown_deadline < *earliest)) {
        earliest = shutdown_deadline;
    }
    if (!earliest) {
        return std::nullopt;
    }

    const auto remaining = std::max(*earliest - std::chrono::steady_clock::now(),
                                    std::chrono::steady_clock::duration::zero());
    const auto nanoseconds = std::chrono::duration_cast<std::chrono::nanoseconds>(remaining);
    timespec timeout{};
    timeout.tv_sec = static_cast<time_t>(
        std::chrono::duration_cast<std::chrono::seconds>(nanoseconds).count());
    timeout.tv_nsec = static_cast<long>(nanoseconds.count() % 1'000'000'000);
    return timeout;
}

int run_event_loop(int queue_fd, quorumkv::FileDescriptor& listener_socket,
                   std::chrono::seconds request_timeout,
                   std::size_t max_pending_output,
                   quorumkv::RequestHandler& request_handler,
                   quorumkv::NodeConnection& node_connections,
                   const quorumkv::NodeServer& node_server,
                   const std::function<void()>& request_stop) {
    constexpr std::size_t event_batch_size = 64;
    constexpr auto shutdown_grace_period = std::chrono::seconds(10);
    quorumkv::ClientConnection client_connections(max_pending_output, request_timeout);
    struct kevent events[event_batch_size];
    std::optional<std::chrono::steady_clock::time_point> shutdown_deadline;
    const int listener_event_fd = listener_socket.get();

    const auto finish = [&](int result) {
        client_connections.stop(queue_fd);
        node_connections.stop(queue_fd);
        return result;
    };
    const auto begin_shutdown = [&]() {
        if (node_server.state() != quorumkv::NodeState::Running) {
            return true;
        }
        request_stop();
        if (!change_filter(queue_fd, listener_event_fd, EVFILT_READ, EV_DELETE) &&
            errno != ENOENT) {
            quorumkv::log_system_error(quorumkv::LogLevel::Error, "server",
                                       "listener_deregister_failed", "kevent");
            return false;
        }
        listener_socket = quorumkv::FileDescriptor(-1);
        node_connections.stop_reconnecting(queue_fd);
        client_connections.begin_drain(queue_fd);
        shutdown_deadline =
            std::chrono::steady_clock::now() + shutdown_grace_period;
        quorumkv::log(quorumkv::LogLevel::Info, "server", "shutdown_drain_started",
                      "Stopped accepting clients; draining in-flight requests");
        return true;
    };

    while (true) {
        if (shutdown_signal_received) {
            shutdown_signal_received = 0;
            if (!begin_shutdown()) {
                return finish(EXIT_FAILURE);
            }
        }

        if (node_server.state() == quorumkv::NodeState::Running) {
            node_connections.connect_due_nodes(queue_fd);
        }

        if (node_server.state() == quorumkv::NodeState::Stopping) {
            if (client_connections.drained()) {
                return finish(EXIT_SUCCESS);
            }
            if (shutdown_deadline &&
                std::chrono::steady_clock::now() >= *shutdown_deadline) {
                quorumkv::log(quorumkv::LogLevel::Warning, "server",
                              "shutdown_drain_deadline_expired",
                              "Closing remaining clients after shutdown drain deadline");
                return finish(EXIT_SUCCESS);
            }
        }

        const auto timeout =
            timeout_until_next_event(client_connections, node_connections,
                                     shutdown_deadline);
        const int event_count =
            kevent(queue_fd, nullptr, 0, events, event_batch_size,
                   timeout ? &*timeout : nullptr);
        if (event_count == -1) {
            // A signal can interrupt kevent(); handle the signal below instead
            // of treating that interruption as an event-loop failure.
            if (errno == EINTR) {
                if (!shutdown_signal_received) {
                    continue;
                }
            } else {
                quorumkv::log_system_error(quorumkv::LogLevel::Error, "server",
                                           "event_wait_failed", "kevent");
                return finish(EXIT_FAILURE);
            }
        }

        bool stop_requested = shutdown_signal_received != 0;
        shutdown_signal_received = 0;
        for (int i = 0; i < event_count; ++i) {
            if (events[i].filter == EVFILT_SIGNAL &&
                (static_cast<int>(events[i].ident) == SIGINT ||
                 static_cast<int>(events[i].ident) == SIGTERM)) {
                stop_requested = true;
            }
        }
        if (stop_requested) {
            shutdown_signal_received = 0;
            if (!begin_shutdown()) {
                return finish(EXIT_FAILURE);
            }
        }

        client_connections.expire_stalled_connections(queue_fd);
        for (int i = 0; i < event_count; ++i) {
            if (events[i].filter == EVFILT_SIGNAL) {
                continue;
            }
            if (static_cast<int>(events[i].ident) == listener_event_fd) {
                if (node_server.state() == quorumkv::NodeState::Running) {
                    client_connections.accept_connections(queue_fd,
                                                         listener_event_fd);
                }
            } else if (node_connections.handles_event(
                           static_cast<int>(events[i].ident))) {
                if (!node_connections.handle_event(
                        queue_fd, static_cast<int>(events[i].ident),
                        events[i].filter == EVFILT_READ, events[i].flags)) {
                    return EXIT_FAILURE;
                }
            } else if (client_connections.handles_event(
                           static_cast<int>(events[i].ident))) {
                client_connections.handle_event(
                    queue_fd, static_cast<int>(events[i].ident), events[i].filter,
                    events[i].flags, events[i].data, request_handler);
            }
        }

        if (node_server.state() == quorumkv::NodeState::Stopping &&
            client_connections.drained()) {
            return finish(EXIT_SUCCESS);
        }
    }
}

}  // namespace

namespace quorumkv {

NodeServer::NodeServer(std::string wal_path)
    : NodeServer(std::move(wal_path),
                 Node{0, "default", "127.0.0.1", 8080}) {}

NodeServer::NodeServer(std::string wal_path, Node node)
    : wal_path_(std::move(wal_path)), local_node_(std::move(node)) {}

NodeServer::NodeServer(std::string wal_path, Node node, std::vector<Node> nodes)
    : wal_path_(std::move(wal_path)), local_node_(std::move(node)),
      nodes_(std::move(nodes)) {}

NodeState NodeServer::state() const {
    return state_;
}

void NodeServer::request_stop() {
    if (state_ == NodeState::Running) {
        transition_to(NodeState::Stopping);
    }
}

void NodeServer::transition_to(NodeState next_state) {
    if (state_ == next_state) {
        return;
    }

    const auto state_name = [](NodeState state) {
        switch (state) {
            case NodeState::Created:
                return "Created";
            case NodeState::Starting:
                return "Starting";
            case NodeState::Running:
                return "Running";
            case NodeState::Stopping:
                return "Stopping";
            case NodeState::Stopped:
                return "Stopped";
            case NodeState::Failed:
                return "Failed";
        }
        return "Unknown";
    };

    quorumkv::log(quorumkv::LogLevel::Info, "server", "state_transition",
                  "Server state: ", state_name(state_), " -> ",
                  state_name(next_state));
    state_ = next_state;
}

int NodeServer::run() {
    constexpr std::size_t max_pending_output = 64 * 1024;
    constexpr auto request_timeout = std::chrono::seconds(30);

    if (state_ != NodeState::Created) {
        const char* current_state =
            state_ == NodeState::Starting
                ? "Starting"
                : state_ == NodeState::Running
                      ? "Running"
                      : state_ == NodeState::Stopping
                            ? "Stopping"
                            : state_ == NodeState::Stopped ? "Stopped" : "Failed";
        quorumkv::log(quorumkv::LogLevel::Error, "server", "invalid_start_state",
                      "Cannot start node from state ", current_state);
        return EXIT_FAILURE;
    }

    transition_to(NodeState::Starting);
    shutdown_signal_received = 0;
    SignalHandlerGuard signal_handlers;
    if (!signal_handlers.install()) {
        transition_to(NodeState::Failed);
        return EXIT_FAILURE;
    }

    int result = EXIT_FAILURE;
    try {
        result = [&]() {
            Storage storage(wal_path_);
            quorumkv::RequestHandler request_handler(storage);

            quorumkv::NodeConnection node_connections;
            if (nodes_ && !node_connections.configure(local_node_, *nodes_)) {
                return EXIT_FAILURE;
            }

            quorumkv::FileDescriptor queue_fd(kqueue());
            if (!queue_fd) {
                quorumkv::log_system_error(quorumkv::LogLevel::Error, "server",
                                           "event_queue_create_failed", "kqueue");
                return EXIT_FAILURE;
            }
            if (!add_signal_filter(queue_fd.get(), SIGINT) ||
                !add_signal_filter(queue_fd.get(), SIGTERM)) {
                quorumkv::log_system_error(quorumkv::LogLevel::Error, "server",
                                           "signal_registration_failed",
                                           "kevent signal registration");
                return EXIT_FAILURE;
            }

            quorumkv::FileDescriptor server_fd(-1);
            if (!create_listener(server_fd, local_node_.host, local_node_.port)) {
                return EXIT_FAILURE;
            }
            if (!change_filter(queue_fd.get(), server_fd.get(), EVFILT_READ,
                               EV_ADD | EV_ENABLE)) {
                quorumkv::log_system_error(quorumkv::LogLevel::Error, "server",
                                           "listener_registration_failed", "kevent");
                return EXIT_FAILURE;
            }

            transition_to(NodeState::Running);
            quorumkv::log(quorumkv::LogLevel::Info, "server", "listening",
                          "QuorumKV server ", local_node_.name, " listening on ",
                          local_node_.host, ':', local_node_.port);
            return run_event_loop(queue_fd.get(), server_fd, request_timeout,
                                  max_pending_output, request_handler,
                                  node_connections, *this,
                                  [this] { request_stop(); });
        }();
    } catch (const quorumkv::WalError& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "server", "wal_initialization_failed",
                      "Could not initialize WAL: ", error.what());
        result = EXIT_FAILURE;
    } catch (const std::exception& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "server", "startup_failed",
                      "Could not start node: ", error.what());
        result = EXIT_FAILURE;
    }

    if (state_ == NodeState::Stopping && result == EXIT_SUCCESS) {
        transition_to(NodeState::Stopped);
    } else {
        transition_to(NodeState::Failed);
    }
    return result;
}

}  // namespace quorumkv

int run_server(const std::string& wal_path) {
    return quorumkv::NodeServer(wal_path).run();
}

int run_server(const std::string& wal_path, const quorumkv::Node& node) {
    return quorumkv::NodeServer(wal_path, node).run();
}

int run_server(const std::string& wal_path, const quorumkv::Node& node,
               const std::vector<quorumkv::Node>& nodes) {
    return quorumkv::NodeServer(wal_path, node, nodes).run();
}
