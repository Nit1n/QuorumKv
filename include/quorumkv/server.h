#pragma once

#include "quorumkv/node.h"

#include <optional>
#include <string>
#include <vector>

namespace quorumkv {

enum class NodeState {
    Created,
    Starting,
    Running,
    Stopping,
    Stopped,
    Failed
};

class NodeServer {
public:
    explicit NodeServer(std::string wal_path = "quorumkv.wal");
    NodeServer(std::string wal_path, quorumkv::Node node);
    NodeServer(std::string wal_path, quorumkv::Node node,
               std::vector<quorumkv::Node> nodes);

    int run();
    NodeState state() const;

private:
    void request_stop();
    void transition_to(NodeState next_state);

    std::string wal_path_;
    quorumkv::Node local_node_;
    std::optional<std::vector<quorumkv::Node>> nodes_;
    NodeState state_ = NodeState::Created;
};

}  // namespace quorumkv

int run_server(const std::string& wal_path = "quorumkv.wal");
int run_server(const std::string& wal_path, const quorumkv::Node& node);
int run_server(const std::string& wal_path, const quorumkv::Node& node,
               const std::vector<quorumkv::Node>& nodes);
