#pragma once

#include "quorumkv/operations.h"
#include "quorumkv/protocol.h"
#include "quorumkv/storage.h"

#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>

namespace quorumkv {

class RequestHandler {
public:
    explicit RequestHandler(Storage& storage);

    std::string handle(std::string_view payload) const;

private:
    std::unordered_map<Operation, std::unique_ptr<Operations>> operations_;
};

}  // namespace quorumkv
