#include "quorumkv/node_config.h"

#include <charconv>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unordered_set>

namespace quorumkv {
namespace {

std::uint32_t parse_node_id(const std::string& text, const std::string& path,
                            std::size_t line_number) {
    std::uint32_t id = 0;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), id);
    if (result.ec != std::errc{} || result.ptr != text.data() + text.size() || id == 0) {
        throw std::runtime_error(path + ":" + std::to_string(line_number) +
                                 ": node ID must be a positive integer");
    }
    return id;
}

std::uint16_t parse_port(const std::string& text, const std::string& path,
                         std::size_t line_number) {
    unsigned int port = 0;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), port);
    if (result.ec != std::errc{} || result.ptr != text.data() + text.size() ||
        port == 0 || port > 65535) {
        throw std::runtime_error(path + ":" + std::to_string(line_number) +
                                 ": port must be an integer between 1 and 65535");
    }
    return static_cast<std::uint16_t>(port);
}

}  // namespace

std::vector<Node> load_nodes_config(const std::string& path) {
    std::ifstream input(path);
    if (!input) {
        throw std::runtime_error("Could not open nodes configuration: " + path);
    }

    std::vector<Node> nodes;
    std::unordered_set<std::uint32_t> node_ids;
    std::unordered_set<std::string> node_names;
    std::string line;
    std::size_t line_number = 0;

    while (std::getline(input, line)) {
        ++line_number;
        const std::size_t comment_start = line.find('#');
        if (comment_start != std::string::npos) {
            line.erase(comment_start);
        }

        std::istringstream fields(line);
        std::string id_text;
        std::string name;
        std::string host;
        std::string port_text;
        std::string extra_field;
        if (!(fields >> id_text)) {
            continue;
        }
        if (!(fields >> name >> host >> port_text) || (fields >> extra_field)) {
            throw std::runtime_error(path + ":" + std::to_string(line_number) +
                                     ": expected '<id> <name> <host> <port>'");
        }

        const std::uint32_t id = parse_node_id(id_text, path, line_number);
        const std::uint16_t port = parse_port(port_text, path, line_number);
        if (!node_ids.insert(id).second) {
            throw std::runtime_error(path + ":" + std::to_string(line_number) +
                                     ": duplicate node ID " + id_text);
        }
        if (!node_names.insert(name).second) {
            throw std::runtime_error(path + ":" + std::to_string(line_number) +
                                     ": duplicate node name " + name);
        }

        nodes.push_back(Node{id, name, host, port});
    }

    if (input.bad()) {
        throw std::runtime_error("Could not read nodes configuration: " + path);
    }
    if (nodes.empty()) {
        throw std::runtime_error("Nodes configuration contains no nodes: " + path);
    }
    return nodes;
}

}  // namespace quorumkv
