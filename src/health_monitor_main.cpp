#include "quorumkv/health_monitor.h"
#include "quorumkv/logging.h"
#include "quorumkv/node_config.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <exception>
#include <poll.h>
#include <string>
#include <vector>

namespace {

constexpr auto monitor_interval = std::chrono::seconds(10);
constexpr auto health_check_timeout = std::chrono::seconds(2);
volatile std::sig_atomic_t stop_requested = 0;

void handle_shutdown_signal(int) {
    stop_requested = 1;
}

bool parse_arguments(int argc, char* argv[], std::string& config_path) {
    if (argc != 3 || std::string(argv[1]) != "--config") {
        quorumkv::log(quorumkv::LogLevel::Error, "health_monitor", "invalid_arguments",
                      "Usage: ", argv[0], " --config PATH");
        return false;
    }
    config_path = argv[2];
    return true;
}

void print_snapshot(const std::vector<quorumkv::Node>& nodes) {
    quorumkv::log(quorumkv::LogLevel::Info, "health_monitor",
                  "health_snapshot_started", "Checking configured cluster nodes");

    for (const quorumkv::Node& node : nodes) {
        const quorumkv::HealthCheckResult result =
            quorumkv::check_node_health(node, health_check_timeout);
        quorumkv::log(result.healthy ? quorumkv::LogLevel::Info
                                     : quorumkv::LogLevel::Warning,
                      "health_monitor", "node_health_check",
                      "node=", result.node.id, " name=", result.node.name,
                      " endpoint=", result.node.host, ':', result.node.port,
                      " status=", result.healthy ? "UP" : "DOWN",
                      " rtt_ms=", result.latency.count(),
                      result.healthy ? "" : " detail=", result.detail);
    }
}

bool wait_until(std::chrono::steady_clock::time_point deadline) {
    const auto remaining = deadline - std::chrono::steady_clock::now();
    const auto timeout =
        std::chrono::ceil<std::chrono::milliseconds>(remaining).count();
    const int result = poll(nullptr, 0, static_cast<int>(std::max<std::int64_t>(0, timeout)));
    if (result == -1 && errno != EINTR) {
        quorumkv::log_system_error(quorumkv::LogLevel::Error, "health_monitor",
                                   "health_check_wait_failed",
                                   "Could not wait for next health-check cycle");
        return false;
    }
    return true;
}

}  // namespace

int main(int argc, char* argv[]) {
    std::string config_path;
    if (!parse_arguments(argc, argv, config_path)) {
        return 2;
    }

    try {
        const std::vector<quorumkv::Node> nodes =
            quorumkv::load_nodes_config(config_path);
        const auto previous_sigint = std::signal(SIGINT, handle_shutdown_signal);
        const auto previous_sigterm = std::signal(SIGTERM, handle_shutdown_signal);
        if (previous_sigint == SIG_ERR || previous_sigterm == SIG_ERR) {
            quorumkv::log(quorumkv::LogLevel::Error, "health_monitor",
                          "signal_handler_install_failed",
                          "Could not install shutdown signal handlers");
            return 1;
        }

        while (!stop_requested) {
            const auto cycle_started = std::chrono::steady_clock::now();
            print_snapshot(nodes);
            const auto next_check = quorumkv::next_health_check_at(
                cycle_started, std::chrono::steady_clock::now(),
                monitor_interval);
            if (stop_requested || !wait_until(next_check)) {
                break;
            }
        }
    } catch (const std::exception& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "health_monitor", "startup_failed",
                      error.what());
        return 1;
    }
    return 0;
}
