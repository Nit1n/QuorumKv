#pragma once

#include "quorumkv/node.h"

#include <string>
#include <vector>

namespace quorumkv {

std::vector<Node> load_nodes_config(const std::string& path);

}  // namespace quorumkv
