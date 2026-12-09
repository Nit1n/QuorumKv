#include "quorumkv/health_monitor.h"
#include "quorumkv/logging.h"
#include "test_support.h"

#include <cstdint>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <thread>

namespace {

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

/* Verifies a valid HEALTH response produces an UP result with node metadata. */
void test_monitor_checks_node_health() {
    test_support::LoopbackListener listener;
    const std::uint16_t port = listener.port();
    std::string received_request;
    std::thread mock_node([&listener, &received_request] {
        test_support::ScopedSocket connection(accept(listener.fd(), nullptr, nullptr));
        if (connection.get() < 0) {
            return;
        }
        received_request =
            test_support::receive_length_prefixed_frame(connection.get());
        std::string frame;
        test_support::append_length_prefixed_frame(frame, "OK HEALTHY");
        test_support::send_all(connection.get(), frame);
    });

    const quorumkv::Node node{42, "monitor-test", "127.0.0.1", port};
    const quorumkv::HealthCheckResult result =
        quorumkv::check_node_health(node, std::chrono::seconds(2));
    mock_node.join();
    require(received_request == "HEALTH",
            "Monitor did not send the HEALTH request");
    require(result.healthy, "Monitor did not recognize a healthy node");
    require(result.node.id == node.id && result.node.name == node.name &&
                result.node.host == node.host && result.node.port == node.port,
            "Health result did not retain node connection details");
    require(result.detail == "healthy", "Health result detail was incorrect");
}

/* Verifies a node that closes its socket without replying is considered unhealthy. */
void test_monitor_reports_node_that_closes_connection() {
    test_support::LoopbackListener listener;
    const std::uint16_t port = listener.port();
    std::thread mock_node([&listener] {
        test_support::ScopedSocket connection(accept(listener.fd(), nullptr, nullptr));
    });

    const quorumkv::Node node{43, "closed-connection", "127.0.0.1", port};
    const quorumkv::HealthCheckResult result =
        quorumkv::check_node_health(node, std::chrono::seconds(2));
    mock_node.join();
    require(!result.healthy,
            "Monitor reported a node that closed the connection as healthy");
}

/* Verifies a connected but silent node is marked unhealthy when its deadline expires. */
void test_monitor_times_out_when_node_does_not_reply() {
    test_support::LoopbackListener listener;
    const std::uint16_t port = listener.port();
    std::thread mock_node([&listener] {
        test_support::ScopedSocket connection(accept(listener.fd(), nullptr, nullptr));
        if (connection.get() >= 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    });

    const quorumkv::Node node{44, "silent-node", "127.0.0.1", port};
    const quorumkv::HealthCheckResult result =
        quorumkv::check_node_health(node, std::chrono::milliseconds(20));
    mock_node.join();
    require(!result.healthy, "Monitor reported a silent node as healthy");
    require(result.detail == "Health check timed out",
            "Silent node did not produce the timeout detail");
}

/* Verifies response frames larger than the protocol limit are rejected. */
void test_monitor_rejects_oversized_response() {
    test_support::LoopbackListener listener;
    const std::uint16_t port = listener.port();
    std::thread mock_node([&listener] {
        test_support::ScopedSocket connection(accept(listener.fd(), nullptr, nullptr));
        if (connection.get() >= 0) {
            const std::string oversized_prefix{0, 1, 0, 0};
            test_support::send_all(connection.get(), oversized_prefix);
        }
    });

    const quorumkv::Node node{45, "oversized-response", "127.0.0.1", port};
    const quorumkv::HealthCheckResult result =
        quorumkv::check_node_health(node, std::chrono::seconds(2));
    mock_node.join();
    require(!result.healthy, "Monitor accepted an oversized health response");
    require(result.detail ==
                "Node health response exceeds the maximum frame size",
            "Oversized response did not produce the expected failure detail");
}

/* Verifies regular polling cadence and prevents immediate catch-up after slow cycles. */
void test_monitor_schedules_cycles_without_catch_up_bursts() {
    const auto started = std::chrono::steady_clock::time_point{};
    const auto interval = std::chrono::seconds(10);
    require(quorumkv::next_health_check_at(
                started, started + std::chrono::seconds(4), interval) ==
                started + interval,
            "Monitor did not retain the regular polling cadence");
    require(quorumkv::next_health_check_at(
                started, started + std::chrono::seconds(13), interval) ==
                started + std::chrono::seconds(23),
            "Monitor scheduled an immediate catch-up cycle after a slow snapshot");
}

}  // namespace

int main() {
    try {
        test_monitor_checks_node_health();
        test_monitor_reports_node_that_closes_connection();
        test_monitor_times_out_when_node_does_not_reply();
        test_monitor_rejects_oversized_response();
        test_monitor_schedules_cycles_without_catch_up_bursts();
        quorumkv::log(quorumkv::LogLevel::Info, "health_monitor_test", "passed",
                      "Health monitor tests passed");
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "health_monitor_test", "failed",
                      "Health monitor test failed: ", error.what());
        return EXIT_FAILURE;
    }
}
