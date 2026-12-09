#include "internal_rpc.pb.h"
#include "quorumkv/logging.h"

#include <cstdlib>
#include <stdexcept>
#include <string>

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

/* Verifies AppendEntries request and response fields survive Protobuf serialization. */
void test_append_entries_round_trip() {
    quorumkv::rpc::RpcRequest request;
    request.set_request_id(1);
    auto* append_entries = request.mutable_append_entries();
    append_entries->set_term(4);
    append_entries->set_leader_id(1);
    append_entries->set_prev_log_index(12);
    append_entries->set_prev_log_term(3);
    append_entries->set_leader_commit(10);
    auto* entry = append_entries->add_entries();
    entry->set_term(4);
    entry->set_command("PUT key value");

    std::string payload;
    require(request.SerializeToString(&payload), "Could not serialize AppendEntries");
    quorumkv::rpc::RpcRequest decoded;
    require(decoded.ParseFromString(payload), "Could not parse AppendEntries");
    require(decoded.request_id() == 1, "AppendEntries request ID was not preserved");
    require(decoded.rpc_case() == quorumkv::rpc::RpcRequest::kAppendEntries,
            "AppendEntries RPC type was not preserved");
    require(decoded.append_entries().term() == 4, "AppendEntries term was not preserved");
    require(decoded.append_entries().leader_id() == 1,
            "AppendEntries leader ID was not preserved");
    require(decoded.append_entries().prev_log_index() == 12,
            "AppendEntries previous log index was not preserved");
    require(decoded.append_entries().prev_log_term() == 3,
            "AppendEntries previous log term was not preserved");
    require(decoded.append_entries().leader_commit() == 10,
            "AppendEntries commit index was not preserved");
    require(decoded.append_entries().entries_size() == 1,
            "AppendEntries log entry was not preserved");
    require(decoded.append_entries().entries(0).command() == "PUT key value",
            "AppendEntries command was not preserved");

    quorumkv::rpc::RpcResponse response;
    response.set_request_id(1);
    auto* append_response = response.mutable_append_entries();
    append_response->set_term(4);
    append_response->set_success(true);
    append_response->set_match_index(13);

    require(response.SerializeToString(&payload),
            "Could not serialize AppendEntries response");
    quorumkv::rpc::RpcResponse decoded_response;
    require(decoded_response.ParseFromString(payload),
            "Could not parse AppendEntries response");
    require(decoded_response.rpc_case() == quorumkv::rpc::RpcResponse::kAppendEntries,
            "AppendEntries response type was not preserved");
    require(decoded_response.append_entries().match_index() == 13,
            "AppendEntries match index was not preserved");
}

/* Verifies RequestVote request and response fields survive Protobuf serialization. */
void test_request_vote_round_trip() {
    quorumkv::rpc::RpcRequest request;
    request.set_request_id(2);
    auto* vote = request.mutable_request_vote();
    vote->set_term(5);
    vote->set_candidate_id(2);
    vote->set_last_log_index(20);
    vote->set_last_log_term(4);

    std::string payload;
    require(request.SerializeToString(&payload), "Could not serialize RequestVote");
    quorumkv::rpc::RpcRequest decoded;
    require(decoded.ParseFromString(payload), "Could not parse RequestVote");
    require(decoded.rpc_case() == quorumkv::rpc::RpcRequest::kRequestVote,
            "RequestVote RPC type was not preserved");
    require(decoded.request_vote().candidate_id() == 2,
            "RequestVote candidate ID was not preserved");
    require(decoded.request_vote().last_log_index() == 20,
            "RequestVote last log index was not preserved");

    quorumkv::rpc::RpcResponse response;
    response.set_request_id(2);
    response.mutable_request_vote()->set_term(5);
    response.mutable_request_vote()->set_vote_granted(true);
    require(response.SerializeToString(&payload),
            "Could not serialize RequestVote response");
    quorumkv::rpc::RpcResponse decoded_response;
    require(decoded_response.ParseFromString(payload),
            "Could not parse RequestVote response");
    require(decoded_response.rpc_case() == quorumkv::rpc::RpcResponse::kRequestVote,
            "RequestVote response type was not preserved");
    require(decoded_response.request_vote().vote_granted(),
            "RequestVote vote result was not preserved");
}

/* Verifies heartbeat request and response fields survive Protobuf serialization. */
void test_heartbeat_round_trip() {
    quorumkv::rpc::RpcRequest request;
    request.set_request_id(3);
    request.mutable_heartbeat()->set_term(6);
    request.mutable_heartbeat()->set_leader_id(1);
    request.mutable_heartbeat()->set_leader_commit(22);

    std::string payload;
    require(request.SerializeToString(&payload), "Could not serialize Heartbeat");
    quorumkv::rpc::RpcRequest decoded;
    require(decoded.ParseFromString(payload), "Could not parse Heartbeat");
    require(decoded.rpc_case() == quorumkv::rpc::RpcRequest::kHeartbeat,
            "Heartbeat RPC type was not preserved");
    require(decoded.heartbeat().leader_commit() == 22,
            "Heartbeat commit index was not preserved");

    quorumkv::rpc::RpcResponse response;
    response.set_request_id(3);
    response.mutable_heartbeat()->set_term(6);
    response.mutable_heartbeat()->set_success(true);
    require(response.SerializeToString(&payload),
            "Could not serialize Heartbeat response");
    quorumkv::rpc::RpcResponse decoded_response;
    require(decoded_response.ParseFromString(payload),
            "Could not parse Heartbeat response");
    require(decoded_response.rpc_case() == quorumkv::rpc::RpcResponse::kHeartbeat,
            "Heartbeat response type was not preserved");
    require(decoded_response.heartbeat().success(),
            "Heartbeat response status was not preserved");
}

/* Verifies malformed Protobuf bytes are rejected instead of parsed as an RPC. */
void test_malformed_payload_is_rejected() {
    quorumkv::rpc::RpcRequest request;
    require(!request.ParseFromString(std::string("\xff", 1)),
            "Malformed RPC payload was accepted");
}

}  // namespace

int main() {
    try {
        test_append_entries_round_trip();
        test_request_vote_round_trip();
        test_heartbeat_round_trip();
        test_malformed_payload_is_rejected();
        quorumkv::log(quorumkv::LogLevel::Info, "internal_rpc_test", "passed",
                      "Consensus RPC Protobuf tests passed");
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "internal_rpc_test", "failed",
                      "Consensus RPC Protobuf test failed: ", error.what());
        return EXIT_FAILURE;
    }
}
