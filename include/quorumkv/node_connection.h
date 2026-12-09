#pragma once

#include "internal_rpc.pb.h"
#include "quorumkv/node.h"

#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace quorumkv {

class NodeConnection {
public:
    explicit NodeConnection(
        std::chrono::milliseconds retry_window =
            std::chrono::milliseconds::max());
    ~NodeConnection();

    NodeConnection(const NodeConnection&) = delete;
    NodeConnection& operator=(const NodeConnection&) = delete;

    bool configure(const Node& local_node, const std::vector<Node>& nodes);
    void connect_due_nodes(int queue_fd);
    void stop_reconnecting(int queue_fd);
    void stop(int queue_fd);
    bool handles_event(int fd) const;
    bool handle_event(int queue_fd, int fd, bool read_event = false,
                      std::uint16_t event_flags = 0);
    std::optional<std::chrono::steady_clock::time_point> next_retry_at() const;

    // These synchronous calls allow one outstanding request per peer. Do not
    // call them from the server's event-loop thread. send_request() starts the
    // RPC's end-to-end timeout; receive_response() uses that deadline, further
    // capped by its timeout argument.
    std::optional<std::string> send_request(
        std::uint32_t peer_id, const rpc::RpcRequest& request,
        std::chrono::milliseconds timeout = std::chrono::seconds(5));
    std::variant<rpc::RpcResponse, std::string> receive_response(
        std::uint32_t peer_id,
        std::chrono::milliseconds timeout = std::chrono::seconds(5));

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace quorumkv
