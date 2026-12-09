#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <variant>

namespace quorumkv {

enum class Operation {
    GET,
    PUT,
    DELETE,
    HEALTH
};

struct Request {
    Operation operation;
    std::string key;
    std::optional<std::string> value;
};

struct Response {
    bool success;
    std::optional<std::string> value;
    std::optional<std::string> error;
};

struct ParseError {
    std::string message;
};

using RequestParseResult = std::variant<Request, ParseError>;

RequestParseResult parse_request(std::string_view payload);

std::string encode_response(const Response& response);

}  // namespace quorumkv
