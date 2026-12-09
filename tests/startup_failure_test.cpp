#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include "quorumkv/logging.h"
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>
#include "test_support.h"

namespace {

class TemporaryDirectory {
public:
    TemporaryDirectory() {
        std::string pattern = "/tmp/quorumkv-startup-test-XXXXXX";
        std::vector<char> path(pattern.begin(), pattern.end());
        path.push_back('\0');
        char* created = mkdtemp(path.data());
        if (created == nullptr) {
            throw std::runtime_error("Could not create temporary directory");
        }
        path_ = created;
    }

    ~TemporaryDirectory() {
        if (!path_.empty()) {
            std::error_code error;
            std::filesystem::remove_all(path_, error);
        }
    }

    std::string file(const std::string& name) const {
        return path_ + "/" + name;
    }

private:
    std::string path_;
};

struct ProcessResult {
    int status;
    std::string output;
};

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

class ScopedDescriptor {
public:
    explicit ScopedDescriptor(int fd = -1) : fd_(fd) {}

    ~ScopedDescriptor() {
        if (fd_ != -1) {
            close(fd_);
        }
    }

    ScopedDescriptor(const ScopedDescriptor&) = delete;
    ScopedDescriptor& operator=(const ScopedDescriptor&) = delete;

    ScopedDescriptor(ScopedDescriptor&& other) noexcept
        : fd_(std::exchange(other.fd_, -1)) {}

    ScopedDescriptor& operator=(ScopedDescriptor&& other) noexcept {
        if (this != &other) {
            reset();
            fd_ = std::exchange(other.fd_, -1);
        }
        return *this;
    }

    int get() const {
        return fd_;
    }

    void reset() {
        if (fd_ != -1) {
            close(fd_);
            fd_ = -1;
        }
    }

private:
    int fd_;
};

ProcessResult run_server(const std::string& executable,
                         const std::vector<std::string>& arguments) {
    int output_pipe[2];
    require(pipe(output_pipe) == 0, "Could not create child output pipe");
    ScopedDescriptor read_end(output_pipe[0]);
    ScopedDescriptor write_end(output_pipe[1]);

    const pid_t child = fork();
    require(child >= 0, "Could not fork server process");
    if (child == 0) {
        close(read_end.get());
        if (dup2(write_end.get(), STDOUT_FILENO) == -1 ||
            dup2(write_end.get(), STDERR_FILENO) == -1) {
            _exit(126);
        }
        close(write_end.get());

        std::vector<char*> argv;
        argv.reserve(arguments.size() + 2);
        argv.push_back(const_cast<char*>(executable.c_str()));
        for (const std::string& argument : arguments) {
            argv.push_back(const_cast<char*>(argument.c_str()));
        }
        argv.push_back(nullptr);
        execv(executable.c_str(), argv.data());
        _exit(127);
    }

    write_end.reset();
    int status = 0;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
        const pid_t result = waitpid(child, &status, WNOHANG);
        if (result == child) {
            std::string output;
            char buffer[1024];
            ssize_t bytes_read = 0;
            while ((bytes_read = read(read_end.get(), buffer, sizeof(buffer))) > 0) {
                output.append(buffer, static_cast<std::size_t>(bytes_read));
            }
            return {status, output};
        }
        if (result == -1 && errno != EINTR) {
            kill(child, SIGKILL);
            while (waitpid(child, &status, 0) == -1 && errno == EINTR) {
            }
            throw std::runtime_error("Could not wait for server process");
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    kill(child, SIGKILL);
    while (waitpid(child, &status, 0) == -1 && errno == EINTR) {
    }
    throw std::runtime_error("Server did not exit after startup failure");
}

void write_config(const std::string& path, std::uint16_t port,
                  const std::string& peer_host = {}) {
    std::ofstream config(path);
    require(static_cast<bool>(config), "Could not create test node configuration");
    config << "1 local 127.0.0.1 " << port << '\n';
    if (!peer_host.empty()) {
        config << "2 peer " << peer_host << " 8082\n";
    }
    require(static_cast<bool>(config), "Could not write test node configuration");
}

void require_failed_before_listening(const ProcessResult& result,
                                     const std::string& expected_output) {
    require(WIFEXITED(result.status), "Server did not exit normally");
    require(WEXITSTATUS(result.status) != EXIT_SUCCESS,
            "Server unexpectedly started successfully");
    require(result.output.find(expected_output) != std::string::npos,
            "Server output did not contain expected diagnostic: " + expected_output +
                "\nActual output:\n" + result.output);
    require(result.output.find("listening on") == std::string::npos,
            "Server announced that it was listening after startup failure");
    require(result.output.find("Server state: Starting -> Running") ==
                std::string::npos,
            "Server entered Running after startup failure");
    require(result.output.find("Server state: Starting -> Failed") !=
                std::string::npos,
            "Server did not enter Failed after startup failure");
}

/* Verifies startup fails before listening when the WAL parent directory is missing. */
void test_missing_wal_parent_prevents_startup(const std::string& executable,
                                              const TemporaryDirectory& directory) {
    const auto port = test_support::reserve_loopback_port();
    const std::string config_path = directory.file("wal-open-failure.conf");
    write_config(config_path, port);

    const ProcessResult result = run_server(
        executable, {"--config", config_path, "--node-id", "1", "--wal-path",
                     directory.file("missing/node.wal")});
    require_failed_before_listening(result, "Could not initialize WAL:");
}

/* Verifies startup rejects invalid WAL contents before opening the listener. */
void test_invalid_wal_replay_prevents_startup(const std::string& executable,
                                              const TemporaryDirectory& directory) {
    const auto port = test_support::reserve_loopback_port();
    const std::string config_path = directory.file("wal-replay-failure.conf");
    const std::string wal_path = directory.file("invalid.wal");
    write_config(config_path, port);
    {
        std::ofstream wal(wal_path, std::ios::binary);
        require(static_cast<bool>(wal), "Could not create invalid test WAL");
        wal << "invalid WAL contents";
    }

    const ProcessResult result = run_server(
        executable, {"--config", config_path, "--node-id", "1", "--wal-path",
                     wal_path});
    require_failed_before_listening(result, "Invalid WAL record magic");
}

/* Verifies an invalid configured peer address prevents the server from starting. */
void test_invalid_peer_address_prevents_startup(
    const std::string& executable, const TemporaryDirectory& directory) {
    const auto port = test_support::reserve_loopback_port();
    const std::string config_path = directory.file("peer-failure.conf");
    write_config(config_path, port, "not-an-ipv4-address");

    const ProcessResult result = run_server(
        executable, {"--config", config_path, "--node-id", "1", "--wal-path",
                     directory.file("peer-failure.wal")});
    require_failed_before_listening(result, "Invalid IPv4 peer address for peer");
}

/* Verifies binding an occupied port fails startup without entering Running. */
void test_listener_bind_failure_prevents_startup(
    const std::string& executable, const TemporaryDirectory& directory) {
    const test_support::LoopbackListener occupied_socket;
    const std::uint16_t occupied_port = occupied_socket.port();
    const std::string config_path = directory.file("bind-failure.conf");
    write_config(config_path, occupied_port);

    const ProcessResult result = run_server(
        executable, {"--config", config_path, "--node-id", "1", "--wal-path",
                     directory.file("bind-failure.wal")});
    require_failed_before_listening(result, "listener_bind_failed");
}

/* Verifies command-line options that require values are rejected before startup. */
void test_missing_option_values_are_rejected(const std::string& executable) {
    const std::vector<std::string> options{"--wal-path", "--config", "--node-id"};
    for (const std::string& option : options) {
        const ProcessResult result = run_server(executable, {option});
        require(WIFEXITED(result.status) && WEXITSTATUS(result.status) == 2,
                "Missing value for " + option + " did not return exit code 2");
        require(result.output.find("Missing value for " + option) != std::string::npos,
                "Missing-value diagnostic was not printed for " + option);
        require(result.output.find("Server state:") == std::string::npos,
                "Server initialization started despite missing " + option);
    }
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc != 2) {
        quorumkv::log(quorumkv::LogLevel::Error, "startup_failure_test",
                      "invalid_arguments",
                      "Usage: startup_failure_test QUORUMKV_EXECUTABLE");
        return EXIT_FAILURE;
    }

    try {
        const std::string executable = argv[1];
        TemporaryDirectory directory;
        test_missing_wal_parent_prevents_startup(executable, directory);
        test_invalid_wal_replay_prevents_startup(executable, directory);
        test_invalid_peer_address_prevents_startup(executable, directory);
        test_listener_bind_failure_prevents_startup(executable, directory);
        test_missing_option_values_are_rejected(executable);
    } catch (const std::exception& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "startup_failure_test", "failed",
                      "Startup failure test failed: ", error.what());
        return EXIT_FAILURE;
    }

    quorumkv::log(quorumkv::LogLevel::Info, "startup_failure_test", "passed",
                  "Startup failure tests passed");
    return EXIT_SUCCESS;
}
