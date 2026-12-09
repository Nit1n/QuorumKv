#include "quorumkv/protocol.h"

#include <stdexcept>
#include <string_view>
#include <vector>

namespace quorumkv {
namespace {

bool is_whitespace(char character) {
    return character == ' ' || character == '\t' || character == '\n' ||
           character == '\r' || character == '\f' || character == '\v';
}

std::vector<std::string_view> split_tokens(std::string_view payload) {
    std::vector<std::string_view> tokens;
    std::size_t position = 0;
    while (position < payload.size()) {
        while (position < payload.size() && is_whitespace(payload[position])) {
            ++position;
        }
        if (position == payload.size()) {
            break;
        }

        const std::size_t token_start = position;
        while (position < payload.size() && !is_whitespace(payload[position])) {
            ++position;
        }
        tokens.push_back(payload.substr(token_start, position - token_start));
    }
    return tokens;
}

}  // namespace

RequestParseResult parse_request(std::string_view payload) {
    const auto tokens = split_tokens(payload);
    if (tokens.empty()) {
        return ParseError{"Request cannot be empty"};
    }

    Operation operation;
    std::size_t expected_tokens;
    if (tokens[0] == "GET") {
        operation = Operation::GET;
        expected_tokens = 2;
    } else if (tokens[0] == "PUT") {
        operation = Operation::PUT;
        expected_tokens = 3;
    } else if (tokens[0] == "DELETE") {
        operation = Operation::DELETE;
        expected_tokens = 2;
    } else if (tokens[0] == "HEALTH") {
        operation = Operation::HEALTH;
        expected_tokens = 1;
    } else {
        return ParseError{"Unknown operation: " + std::string(tokens[0])};
    }

    if (tokens.size() != expected_tokens) {
        return ParseError{"Operation " + std::string(tokens[0]) + " expects " +
                          std::to_string(expected_tokens - 1) +
                          (expected_tokens == 2 ? " argument" : " arguments")};
    }

    Request request{operation,
                    expected_tokens > 1 ? std::string(tokens[1]) : std::string{},
                    std::nullopt};
    if (operation == Operation::PUT) {
        request.value = std::string(tokens[2]);
    }
    return request;
}

std::string encode_response(const Response& response) {
    if (response.success) {
        if (response.error) {
            throw std::invalid_argument("Successful response cannot contain an error");
        }

        if (response.value) {
            return "OK " + *response.value;
        }
        return "OK";
    }

    if (response.value) {
        throw std::invalid_argument("Failed response cannot contain a value");
    }
    if (!response.error) {
        throw std::invalid_argument("Failed response must contain an error");
    }
    return "ERROR " + *response.error;
}

}  // namespace quorumkv
