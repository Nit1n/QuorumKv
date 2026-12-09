#include "quorumkv/operations.h"

#include <optional>
#include <string>
#include <utility>

namespace quorumkv {

Operations::Operations(Storage& storage) : storage_(storage) {}

GetOperation::GetOperation(Storage& storage) : Operations(storage) {}

Response GetOperation::execute(const Request& request) const {
    std::string value;
    if (!storage_.get(request.key, value)) {
        return {false, std::nullopt, "Key not found"};
    }
    return {true, std::move(value), std::nullopt};
}

PutOperation::PutOperation(Storage& storage) : Operations(storage) {}

Response PutOperation::execute(const Request& request) const {
    if (!request.value) {
        return {false, std::nullopt, "PUT requires a value"};
    }
    if (request.value->size() > 1024 * 1024) {
        return {false, std::nullopt, "Value exceeds maximum size of 1MB"};
    }
    try {
        storage_.put(request.key, *request.value);
    } catch (const WalError& error) {
        return {false, std::nullopt, "Storage write failed: " + std::string(error.what())};
    }
    return {true, std::nullopt, std::nullopt};
}

DeleteOperation::DeleteOperation(Storage& storage) : Operations(storage) {}

Response DeleteOperation::execute(const Request& request) const {
    try {
        if (!storage_.erase(request.key)) {
            return {false, std::nullopt, "Key not found"};
        }
    } catch (const WalError& error) {
        return {false, std::nullopt, "Storage write failed: " + std::string(error.what())};
    }
    return {true, std::nullopt, std::nullopt};
}

}  // namespace quorumkv
