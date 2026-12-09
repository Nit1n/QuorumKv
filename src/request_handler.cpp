#include "quorumkv/request_handler.h"

#include "internal_rpc.pb.h"
#include "quorumkv/internal_rpc_transport.h"
#include "quorumkv/logging.h"

#include <optional>
#include <string>
#include <stdexcept>

namespace quorumkv {
namespace {

std::string handle_internal_rpc(std::string_view payload) {
    rpc::RpcRequest request;
    rpc::RpcResponse response;
    const std::string_view serialized_request =
        payload.substr(internal_rpc_marker.size());

    if (!request.ParseFromArray(serialized_request.data(),
                                static_cast<int>(serialized_request.size()))) {
        response.set_error("Malformed consensus RPC request");
    } else {
        response.set_request_id(request.request_id());
        if (request.request_id() == 0) {
            response.set_error("RPC request ID must be nonzero");
        } else {
            switch (request.rpc_case()) {
                case rpc::RpcRequest::kAppendEntries:
                    if (request.append_entries().leader_id() == 0) {
                        response.set_error("AppendEntries leader ID must be nonzero");
                    } else {
                        response.set_error(
                            "AppendEntries handling is not implemented");
                    }
                    break;
                case rpc::RpcRequest::kRequestVote:
                    if (request.request_vote().candidate_id() == 0) {
                        response.set_error("RequestVote candidate ID must be nonzero");
                    } else {
                        response.set_error("RequestVote handling is not implemented");
                    }
                    break;
                case rpc::RpcRequest::kHeartbeat:
                    if (request.heartbeat().leader_id() == 0) {
                        response.set_error("Heartbeat leader ID must be nonzero");
                    } else {
                        response.set_error("Heartbeat handling is not implemented");
                    }
                    break;
                case rpc::RpcRequest::RPC_NOT_SET:
                    response.set_error("RPC request type is not set");
                    break;
            }
        }
    }

    std::string serialized_response;
    if (!response.SerializeToString(&serialized_response)) {
        throw std::runtime_error("Could not serialize consensus RPC response");
    }
    std::string response_payload(internal_rpc_marker);
    response_payload.append(serialized_response);
    return response_payload;
}

}  // namespace

RequestHandler::RequestHandler(Storage& storage) {
    operations_.emplace(Operation::GET, std::make_unique<GetOperation>(storage));
    operations_.emplace(Operation::PUT, std::make_unique<PutOperation>(storage));
    operations_.emplace(Operation::DELETE, std::make_unique<DeleteOperation>(storage));
}

std::string RequestHandler::handle(std::string_view payload) const {
    if (payload.starts_with(internal_rpc_marker)) {
        return handle_internal_rpc(payload);
    }

    const auto parsed_request = parse_request(payload);
    Response response;
    if (const auto* request = std::get_if<Request>(&parsed_request)) {
        if (request->operation == Operation::HEALTH) {
            response = {true, "HEALTHY", std::nullopt};
        } else {
            const auto operation = operations_.find(request->operation);
            if (operation == operations_.end()) {
                response = {false, std::nullopt, "Unknown operation"};
            } else {
                response = operation->second->execute(*request);
            }
        }
    } else {
        const auto& error = std::get<ParseError>(parsed_request);
        response = {false, std::nullopt, error.message};
    }
    try {
        return encode_response(response);
    } catch (const std::invalid_argument& error) {
        log(LogLevel::Error, "request_handler", "response_encoding_failed",
            "Could not encode response: ", error.what());
        return "ERROR Internal server error";
    }
}

}  // namespace quorumkv
