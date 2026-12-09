#include "quorumkv/client_connection.h"
#include "quorumkv/file_descriptor.h"
#include "quorumkv/logging.h"
#include "quorumkv/node_connection.h"
#include "quorumkv/request_handler.h"
#include "quorumkv/storage.h"
#include "test_support.h"

#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <stdexcept>
#include <string>
#include <thread>
#include <sys/event.h>
#include <sys/socket.h>
#include <unistd.h>
#include <variant>
#include <vector>

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

class TemporaryWalFile {
public:
    TemporaryWalFile() {
        std::string pattern = "/tmp/quorumkv-rpc-transport-test-XXXXXX";
        std::vector<char> path(pattern.begin(), pattern.end());
        path.push_back('\0');
        const int fd = mkstemp(path.data());
        if (fd == -1) {
            throw std::runtime_error("Could not create temporary WAL file");
        }
        if (close(fd) == -1) {
            unlink(path.data());
            throw std::runtime_error("Could not close temporary WAL file");
        }
        path_ = path.data();
    }

    ~TemporaryWalFile() {
        if (!path_.empty()) {
            unlink(path_.c_str());
        }
    }

    const std::string& path() const {
        return path_;
    }

private:
    std::string path_;
};

class RpcReceiver {
public:
    explicit RpcReceiver(quorumkv::RequestHandler& request_handler)
        : listener_(4), queue_fd_(kqueue()) {
        require(static_cast<bool>(queue_fd_), "Could not create RPC kqueue");

        const int flags = fcntl(listener_.fd(), F_GETFL, 0);
        require(flags != -1 &&
                    fcntl(listener_.fd(), F_SETFL, flags | O_NONBLOCK) != -1,
                "Could not make RPC listener nonblocking");

        struct kevent change;
        EV_SET(&change, static_cast<uintptr_t>(listener_.fd()), EVFILT_READ,
               EV_ADD | EV_ENABLE, 0, 0, nullptr);
        require(kevent(queue_fd_.get(), &change, 1, nullptr, 0, nullptr) == 0,
                "Could not register RPC listener");

        thread_ = std::thread([this, &request_handler] { run(request_handler); });
    }

    ~RpcReceiver() {
        stop_ = true;
        if (thread_.joinable()) {
            thread_.join();
        }
    }

    std::uint16_t port() const {
        return listener_.port();
    }

    void delay_next_response(std::chrono::milliseconds delay) {
        response_delay_ms_ = delay.count();
    }

private:
    void run(quorumkv::RequestHandler& request_handler) {
        quorumkv::ClientConnection clients(64 * 1024, std::chrono::seconds(5));
        struct kevent events[16];
        while (!stop_) {
            timespec timeout{0, 100'000'000};
            const int count =
                kevent(queue_fd_.get(), nullptr, 0, events, 16, &timeout);
            if (count == -1) {
                if (errno == EINTR) {
                    continue;
                }
                return;
            }

            for (int i = 0; i < count; ++i) {
                const int fd = static_cast<int>(events[i].ident);
                if (fd == listener_.fd()) {
                    clients.accept_connections(queue_fd_.get(), listener_.fd());
                } else if (clients.handles_event(fd)) {
                    const auto delay =
                        response_delay_ms_.exchange(0, std::memory_order_relaxed);
                    if (delay > 0) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(delay));
                    }
                    clients.handle_event(queue_fd_.get(), fd, events[i].filter,
                                         events[i].flags, events[i].data,
                                         request_handler);
                }
            }
        }
    }

    test_support::LoopbackListener listener_;
    quorumkv::FileDescriptor queue_fd_;
    std::atomic<bool> stop_{false};
    std::atomic<std::int64_t> response_delay_ms_{0};
    std::thread thread_;
};

/* Verifies framed peer RPCs preserve IDs/types, return receiver errors, and honor deadlines. */
void test_peer_request_receives_parsed_rpc_response() {
    TemporaryWalFile wal_file;
    Storage storage(wal_file.path());
    quorumkv::RequestHandler request_handler(storage);
    RpcReceiver receiver(request_handler);

    quorumkv::FileDescriptor queue_fd(kqueue());
    require(static_cast<bool>(queue_fd), "Could not create sender kqueue");
    const quorumkv::Node local_node{1, "sender", "127.0.0.1", 0};
    const quorumkv::Node remote_node{2, "receiver", "127.0.0.1", receiver.port()};
    quorumkv::NodeConnection connections;
    require(connections.configure(local_node, {local_node, remote_node}),
            "Could not configure RPC peer");

    quorumkv::rpc::RpcRequest heartbeat_request;
    heartbeat_request.set_request_id(42);
    heartbeat_request.mutable_heartbeat()->set_term(3);
    heartbeat_request.mutable_heartbeat()->set_leader_id(local_node.id);
    heartbeat_request.mutable_heartbeat()->set_leader_commit(0);

    connections.connect_due_nodes(queue_fd.get());
    bool request_sent = false;
    const auto connect_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (!request_sent && std::chrono::steady_clock::now() < connect_deadline) {
        const auto send_error =
            connections.send_request(remote_node.id, heartbeat_request,
                                     std::chrono::seconds(1));
        if (!send_error) {
            request_sent = true;
            break;
        }
        require(*send_error == "Peer is not connected",
                "Could not send RPC request to peer");

        struct kevent events[8];
        timespec timeout{0, 100'000'000};
        const int count = kevent(queue_fd.get(), nullptr, 0, events, 8, &timeout);
        require(count >= 0, "Could not wait for outgoing RPC connection");
        for (int i = 0; i < count; ++i) {
            const int fd = static_cast<int>(events[i].ident);
            if (connections.handles_event(fd)) {
                require(connections.handle_event(queue_fd.get(), fd),
                        "Could not complete outgoing RPC connection");
            }
        }
    }
    require(request_sent, "Timed out connecting to RPC receiver");

    auto response_result =
        connections.receive_response(remote_node.id, std::chrono::seconds(3));
    const auto* response = std::get_if<quorumkv::rpc::RpcResponse>(&response_result);
    require(response != nullptr, "Could not receive and parse RPC response");
    require(response->request_id() == heartbeat_request.request_id(),
            "RPC response did not match request ID");
    require(response->rpc_case() == quorumkv::rpc::RpcResponse::RPC_NOT_SET,
            "Unimplemented heartbeat unexpectedly returned an RPC result");
    require(response->error() == "Heartbeat handling is not implemented",
            "RPC receiver returned an unexpected response");

    quorumkv::rpc::RpcRequest append_entries_request;
    append_entries_request.set_request_id(43);
    append_entries_request.mutable_append_entries()->set_term(3);
    append_entries_request.mutable_append_entries()->set_leader_id(local_node.id);
    require(!connections.send_request(remote_node.id, append_entries_request),
            "Could not send AppendEntries request");
    response_result =
        connections.receive_response(remote_node.id, std::chrono::seconds(3));
    response = std::get_if<quorumkv::rpc::RpcResponse>(&response_result);
    require(response != nullptr, "Could not receive AppendEntries response");
    require(response->request_id() == append_entries_request.request_id(),
            "AppendEntries response did not match request ID");
    require(response->error() == "AppendEntries handling is not implemented",
            "AppendEntries response was unexpected");

    quorumkv::rpc::RpcRequest vote_request;
    vote_request.set_request_id(44);
    vote_request.mutable_request_vote()->set_term(4);
    vote_request.mutable_request_vote()->set_candidate_id(local_node.id);
    require(!connections.send_request(remote_node.id, vote_request),
            "Could not send RequestVote request");
    response_result =
        connections.receive_response(remote_node.id, std::chrono::seconds(3));
    response = std::get_if<quorumkv::rpc::RpcResponse>(&response_result);
    require(response != nullptr, "Could not receive RequestVote response");
    require(response->request_id() == vote_request.request_id(),
            "RequestVote response did not match request ID");
    require(response->error() == "RequestVote handling is not implemented",
            "RequestVote response was unexpected");

    quorumkv::rpc::RpcRequest delayed_request;
    delayed_request.set_request_id(45);
    delayed_request.mutable_heartbeat()->set_term(5);
    delayed_request.mutable_heartbeat()->set_leader_id(local_node.id);
    delayed_request.mutable_heartbeat()->set_leader_commit(0);

    receiver.delay_next_response(std::chrono::milliseconds(500));
    const auto rpc_started_at = std::chrono::steady_clock::now();
    require(!connections.send_request(remote_node.id, delayed_request,
                                      std::chrono::milliseconds(250)),
            "Could not send request for RPC deadline test");
    response_result =
        connections.receive_response(remote_node.id, std::chrono::seconds(3));
    const auto elapsed =
        std::chrono::steady_clock::now() - rpc_started_at;
    const auto* timeout_error = std::get_if<std::string>(&response_result);
    require(timeout_error != nullptr,
            "Delayed RPC response unexpectedly arrived before its deadline");
    require(timeout_error->find("Timed out") != std::string::npos,
            "Delayed RPC did not report a timeout");
    require(elapsed < std::chrono::seconds(1),
            "Response wait extended the send_request RPC deadline");
    require(connections.next_retry_at().has_value(),
            "RPC timeout did not restart peer retry scheduling");
}

}  // namespace

int main() {
    try {
        test_peer_request_receives_parsed_rpc_response();
        quorumkv::log(quorumkv::LogLevel::Info, "rpc_transport_test", "passed",
                      "RPC transport tests passed");
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "rpc_transport_test", "failed",
                      "RPC transport test failed: ", error.what());
        return EXIT_FAILURE;
    }
}
