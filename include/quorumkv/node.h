#pragma once

#include <cstdint>
#include <string>

namespace quorumkv {

struct Node {
    std::uint32_t id;
    std::string name;
    std::string host;
    std::uint16_t port;
};

}  // namespace quorumkv
