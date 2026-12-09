#include "quorumkv/server.h"
#include "quorumkv/node_config.h"
#include "quorumkv/logging.h"

#include <charconv>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <system_error>
#include <vector>

namespace {

struct CommandLineOptions {
    std::string wal_path = "quorumkv.wal";
    std::optional<std::string> config_path;
    std::optional<std::uint32_t> node_id;
};

bool parse_arguments(int argc, char* argv[], CommandLineOptions& options) {
    for (int i = 1; i < argc; ++i) {
        const std::string argument = argv[i];
        if (argument == "--wal-path" || argument == "--config" ||
            argument == "--node-id") {
            if (i + 1 >= argc) {
                quorumkv::log(quorumkv::LogLevel::Error, "main", "argument_missing_value",
                              "Missing value for ", argument);
                return false;
            }

            const std::string value = argv[++i];
            if (argument == "--wal-path") {
                options.wal_path = value;
            } else if (argument == "--config") {
                options.config_path = value;
            } else {
                std::uint32_t parsed_id = 0;
                const auto result =
                    std::from_chars(value.data(), value.data() + value.size(), parsed_id);
                if (result.ec != std::errc{} ||
                    result.ptr != value.data() + value.size() || parsed_id == 0) {
                    quorumkv::log(quorumkv::LogLevel::Error, "main", "invalid_node_id",
                                  "--node-id must be a positive integer");
                    return false;
                }
                options.node_id = parsed_id;
            }
        } else {
            quorumkv::log(quorumkv::LogLevel::Error, "main", "unknown_argument",
                          "Unknown argument: ", argument,
                          ". Usage: ", argv[0],
                          " [--wal-path PATH] [--config PATH --node-id ID]");
            return false;
        }
    }

    if (options.config_path.has_value() != options.node_id.has_value()) {
        quorumkv::log(quorumkv::LogLevel::Error, "main", "incomplete_node_configuration",
                      "--config and --node-id must be specified together");
        return false;
    }

    return true;
}

}  // namespace

int main(int argc, char* argv[]) {
    CommandLineOptions options;
    if (!parse_arguments(argc, argv, options)) {
        return 2;
    }

    if (!options.config_path) {
        quorumkv::NodeServer server(options.wal_path);
        return server.run();
    }

    try {
        const std::vector<quorumkv::Node> nodes =
            quorumkv::load_nodes_config(*options.config_path);
        for (const quorumkv::Node& node : nodes) {
            if (node.id == *options.node_id) {
                quorumkv::NodeServer server(options.wal_path, node, nodes);
                return server.run();
            }
        }
        quorumkv::log(quorumkv::LogLevel::Error, "main", "node_id_not_configured",
                      "Node ID ", *options.node_id, " is not present in ",
                      *options.config_path);
        return 2;
    } catch (const std::exception& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "main", "startup_failed",
                      error.what());
        return 1;
    }
}