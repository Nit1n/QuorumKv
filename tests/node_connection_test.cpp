#include "quorumkv/file_descriptor.h"
#include "quorumkv/logging.h"
#include "quorumkv/node_connection.h"
#include "test_support.h"

#include <arpa/inet.h>
#include <chrono>
#include <cstdlib>
#include <poll.h>
#include <stdexcept>
#include <sys/event.h>
#include <sys/socket.h>
#include <thread>
#include <vector>

namespace {

/* Fails the test immediately when a setup or retry-policy expectation is unmet. */
void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

/* Waits for an asynchronous refusal if needed, then returns its scheduled delay. */
std::chrono::milliseconds wait_for_failed_attempt(
    quorumkv::NodeConnection& connections, int queue_fd) {
    const auto completion_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (std::chrono::steady_clock::now() < completion_deadline) {
        const auto retry_at = connections.next_retry_at();
        if (retry_at) {
            const auto delay =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    *retry_at - std::chrono::steady_clock::now());
            if (delay > std::chrono::milliseconds::zero() &&
                delay <= std::chrono::seconds(30)) {
                return delay;
            }
        }

        struct kevent event;
        timespec timeout{0, 100'000'000};
        const int event_count = kevent(queue_fd, nullptr, 0, &event, 1, &timeout);
        require(event_count >= 0, "Could not wait for peer connection result");
        if (event_count == 0) {
            continue;
        }
        const int fd = static_cast<int>(event.ident);
        if (connections.handles_event(fd)) {
            require(connections.handle_event(queue_fd, fd),
                    "Could not process peer connection result");
        }
    }
    throw std::runtime_error("Peer connection attempt did not fail before the test deadline");
}

/* Verifies refused peer connections retry with increasing jittered delays. */
void test_failed_connections_use_exponential_backoff() {
    quorumkv::FileDescriptor queue_fd(kqueue());
    require(static_cast<bool>(queue_fd), "Could not create kqueue");

    const auto peer_port = test_support::reserve_loopback_port();

    quorumkv::Node local_node{1, "local", "127.0.0.1", 1};
    quorumkv::Node peer{2, "peer", "127.0.0.1", peer_port};
    quorumkv::NodeConnection connections;
    require(connections.configure(local_node, {local_node, peer}),
            "Could not configure peer connection");

    const auto verify_backoff_window = [&](std::chrono::milliseconds minimum,
                                           std::chrono::milliseconds maximum) {
        const auto retry_at = connections.next_retry_at();
        require(retry_at.has_value(), "Failed attempt did not schedule a retry");
        std::this_thread::sleep_until(*retry_at);
        connections.connect_due_nodes(queue_fd.get());

        const auto delay = wait_for_failed_attempt(connections, queue_fd.get());
        require(delay >= minimum - std::chrono::milliseconds(25) &&
                    delay <= maximum,
                "Peer retry delay was outside the expected exponential backoff window");
    };

    connections.connect_due_nodes(queue_fd.get());
    const auto first_delay =
        wait_for_failed_attempt(connections, queue_fd.get());
    require(first_delay >= std::chrono::milliseconds(225) &&
                first_delay <= std::chrono::milliseconds(500),
            "First retry delay was outside the initial jitter window");

    verify_backoff_window(std::chrono::milliseconds(500),
                          std::chrono::milliseconds(1000));
    verify_backoff_window(std::chrono::milliseconds(1000),
                          std::chrono::milliseconds(2000));
}

/* Verifies retries stop after a configured retry window expires. */
void test_retry_window_expires_and_stops_future_attempts() {
    quorumkv::FileDescriptor queue_fd(kqueue());
    require(static_cast<bool>(queue_fd), "Could not create kqueue");

    const auto peer_port = test_support::reserve_loopback_port();

    quorumkv::Node local_node{1, "local", "127.0.0.1", 1};
    quorumkv::Node peer{2, "peer", "127.0.0.1", peer_port};
    quorumkv::NodeConnection connections(std::chrono::milliseconds(100));
    require(connections.configure(local_node, {local_node, peer}),
            "Could not configure peer connection");

    connections.connect_due_nodes(queue_fd.get());
    const auto retry_window_deadline = connections.next_retry_at();
    require(retry_window_deadline.has_value(),
            "First failed connection did not expose a retry deadline");
    std::this_thread::sleep_until(*retry_window_deadline);
    connections.connect_due_nodes(queue_fd.get());

    require(!connections.next_retry_at().has_value(),
            "Peer still had a retry scheduled after its retry window expired");
    connections.connect_due_nodes(queue_fd.get());
    require(!connections.next_retry_at().has_value(),
            "Peer was retried after its retry window had expired");
}

/* Verifies shutdown cancels pending peer retries and prevents new attempts. */
void test_stop_reconnecting_cancels_attempts_and_retry_deadlines() {
    quorumkv::FileDescriptor queue_fd(kqueue());
    require(static_cast<bool>(queue_fd), "Could not create kqueue");

    const auto peer_port = test_support::reserve_loopback_port();

    quorumkv::Node local_node{1, "local", "127.0.0.1", 1};
    quorumkv::Node peer{2, "peer", "127.0.0.1", peer_port};
    quorumkv::NodeConnection connections;
    require(connections.configure(local_node, {local_node, peer}),
            "Could not configure peer connection");
    connections.connect_due_nodes(queue_fd.get());

    connections.stop_reconnecting(queue_fd.get());
    require(!connections.next_retry_at().has_value(),
            "Stopped peer manager still reports a retry deadline");
    connections.connect_due_nodes(queue_fd.get());
    require(!connections.next_retry_at().has_value(),
            "Peer manager scheduled a retry after reconnects were stopped");
    connections.stop(queue_fd.get());
}

/* Verifies closing an established peer socket schedules and completes reconnection. */
void test_closed_peer_connection_is_detected_and_reconnected() {
    quorumkv::FileDescriptor queue_fd(kqueue());
    require(static_cast<bool>(queue_fd), "Could not create kqueue");

    test_support::LoopbackListener listener(2);
    const auto peer_port = listener.port();
    quorumkv::Node local_node{1, "local", "127.0.0.1", 1};
    quorumkv::Node peer{2, "peer", "127.0.0.1", peer_port};
    quorumkv::NodeConnection connections;
    require(connections.configure(local_node, {local_node, peer}),
            "Could not configure peer connection");

    const auto accept_connection = [&]() {
        pollfd descriptor{listener.fd(), POLLIN, 0};
        require(poll(&descriptor, 1, 3000) == 1,
                "Peer did not reconnect before the test deadline");
        const int accepted = accept(listener.fd(), nullptr, nullptr);
        require(accepted >= 0, "Could not accept outbound peer connection");
        return test_support::ScopedSocket(accepted);
    };

    const auto complete_connection = [&]() {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (connections.next_retry_at() &&
               std::chrono::steady_clock::now() < deadline) {
            struct kevent event;
            timespec timeout{0, 100'000'000};
            const int count =
                kevent(queue_fd.get(), nullptr, 0, &event, 1, &timeout);
            require(count >= 0, "Could not wait for peer connection completion");
            if (count > 0 &&
                connections.handles_event(static_cast<int>(event.ident))) {
                require(connections.handle_event(
                            queue_fd.get(), static_cast<int>(event.ident),
                            event.filter == EVFILT_READ, event.flags),
                        "Could not process peer connection completion");
            }
        }
        require(!connections.next_retry_at(),
                "Peer did not reach the connected state");
    };

    connections.connect_due_nodes(queue_fd.get());
    auto first_connection = accept_connection();
    complete_connection();
    first_connection.reset();

    const auto disconnect_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(3);
    bool disconnect_seen = false;
    while (std::chrono::steady_clock::now() < disconnect_deadline) {
        struct kevent event;
        timespec timeout{0, 100'000'000};
        const int count =
            kevent(queue_fd.get(), nullptr, 0, &event, 1, &timeout);
        require(count >= 0, "Could not wait for peer disconnection");
        if (count > 0 &&
            connections.handles_event(static_cast<int>(event.ident))) {
            require(connections.handle_event(
                        queue_fd.get(), static_cast<int>(event.ident),
                        event.filter == EVFILT_READ, event.flags),
                    "Could not process peer disconnection");
            disconnect_seen = connections.next_retry_at().has_value();
            if (disconnect_seen) {
                break;
            }
        }
    }
    require(disconnect_seen,
            "Closing an established peer did not schedule a reconnect");

    const auto retry_at = connections.next_retry_at();
    require(retry_at.has_value(), "Lost peer has no retry deadline");
    std::this_thread::sleep_until(*retry_at);
    connections.connect_due_nodes(queue_fd.get());
    auto second_connection = accept_connection();
    complete_connection();
    require(!connections.next_retry_at(),
            "Reconnected peer still has a retry deadline");
    connections.stop(queue_fd.get());
}

}  // namespace

/* Runs the peer retry policy test and reports setup or assertion failures. */
int main() {
    try {
        test_failed_connections_use_exponential_backoff();
        test_retry_window_expires_and_stops_future_attempts();
        test_stop_reconnecting_cancels_attempts_and_retry_deadlines();
        test_closed_peer_connection_is_detected_and_reconnected();
        quorumkv::log(quorumkv::LogLevel::Info, "node_connection_test", "passed",
                      "Node connection tests passed");
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "node_connection_test", "failed",
                      "Node connection test failed: ", error.what());
        return EXIT_FAILURE;
    }
}
