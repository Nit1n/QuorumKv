#pragma once

#include "quorumkv/node.h"

#include <chrono>
#include <string>

namespace quorumkv {

struct HealthCheckResult {
    Node node;
    bool healthy;
    std::chrono::milliseconds latency;
    std::string detail;
};

HealthCheckResult check_node_health(
    const Node& node, std::chrono::milliseconds timeout = std::chrono::seconds(2));

std::chrono::steady_clock::time_point next_health_check_at(
    std::chrono::steady_clock::time_point cycle_started,
    std::chrono::steady_clock::time_point cycle_completed,
    std::chrono::seconds interval);

}  // namespace quorumkv
