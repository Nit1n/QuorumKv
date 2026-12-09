#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include "quorumkv/logging.h"
#include <poll.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>
#include "test_support.h"
#include <fcntl.h>

namespace {

class TemporaryDirectory {
public:
    TemporaryDirectory() {
        std::string pattern = "/tmp/quorumkv-shutdown-test-XXXXXX";
        std::vector<char> path(pattern.begin(), pattern.end());
        path.push_back('\0');
        char* created = mkdtemp(path.data());
        if (created == nullptr) {
            throw std::runtime_error("Could not create temporary directory");
        }
        path_ = created;
    }

    ~TemporaryDirectory() {
        std::error_code error;
        std::filesystem::remove_all(path_, error);
    }

    std::string file(const std::string& name) const {
        return path_ + "/" + name;
    }

private:
    std::string path_;
};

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
    int get() const { return fd_; }

private:
    int fd_;
};

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

class ServerProcess {
public:
    ServerProcess(const std::string& executable, const std::string& config_path,
                  const std::string& wal_path) {
        int output_pipe[2];
        require(pipe(output_pipe) == 0, "Could not create server output pipe");
        read_fd_ = output_pipe[0];
        const pid_t child = fork();
        if (child < 0) {
            close(output_pipe[0]);
            close(output_pipe[1]);
            throw std::runtime_error("Could not fork server process");
        }
        if (child == 0) {
            close(output_pipe[0]);
            if (dup2(output_pipe[1], STDOUT_FILENO) == -1 ||
                dup2(output_pipe[1], STDERR_FILENO) == -1) {
                _exit(126);
            }
            close(output_pipe[1]);

            std::vector<std::string> arguments{
                executable, "--config", config_path, "--node-id", "1",
                "--wal-path", wal_path};
            std::vector<char*> argv;
            argv.reserve(arguments.size() + 1);
            for (std::string& argument : arguments) {
                argv.push_back(argument.data());
            }
            argv.push_back(nullptr);
            execv(executable.c_str(), argv.data());
            _exit(127);
        }
        close(output_pipe[1]);
        pid_ = child;
        const int flags = fcntl(read_fd_, F_GETFL, 0);
        require(flags != -1 && fcntl(read_fd_, F_SETFL, flags | O_NONBLOCK) != -1,
                "Could not make server output pipe nonblocking");
    }

    ~ServerProcess() {
        if (pid_ > 0) {
            kill(pid_, SIGKILL);
            int status = 0;
            while (waitpid(pid_, &status, 0) == -1 && errno == EINTR) {
            }
        }
        if (read_fd_ != -1) {
            close(read_fd_);
        }
    }

    void wait_for_output(const std::string& expected,
                         std::chrono::seconds timeout = std::chrono::seconds(5)) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            read_available();
            if (output_.find(expected) != std::string::npos) {
                return;
            }
            pollfd descriptor{read_fd_, POLLIN, 0};
            const int result = poll(&descriptor, 1, 50);
            require(result >= 0 || errno == EINTR, "Could not poll server output");
        }
        throw std::runtime_error("Server did not print expected output: " + expected +
                                 "\nActual output:\n" + output_);
    }

    void send_signal(int signal_number) {
        require(pid_ > 0 && kill(pid_, signal_number) == 0,
                "Could not signal server process");
    }

    int wait_for_exit(std::chrono::seconds timeout = std::chrono::seconds(5)) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        int status = 0;
        while (std::chrono::steady_clock::now() < deadline) {
            read_available();
            const pid_t result = waitpid(pid_, &status, WNOHANG);
            if (result == pid_) {
                pid_ = -1;
                read_available();
                return status;
            }
            require(result >= 0 || errno == EINTR,
                    "Could not wait for server process");
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        throw std::runtime_error("Server did not shut down before the deadline");
    }

    const std::string& output() const {
        return output_;
    }

private:
    void read_available() {
        char buffer[1024];
        while (true) {
            const ssize_t count = read(read_fd_, buffer, sizeof(buffer));
            if (count > 0) {
                output_.append(buffer, static_cast<std::size_t>(count));
                continue;
            }
            if (count == -1 && errno == EINTR) {
                continue;
            }
            return;
        }
    }

    pid_t pid_ = -1;
    int read_fd_ = -1;
    std::string output_;
};

/* Verifies SIGINT and SIGTERM stop the server cleanly while draining an in-flight reply. */
void test_ctrl_c_stops_server_cleanly(const std::string& executable,
                                      const TemporaryDirectory& directory,
                                      int signal_number,
                                      const std::string& suffix) {
    const std::uint16_t port = test_support::reserve_loopback_port();
    const std::string config_path = directory.file("nodes-" + suffix + ".conf");
    {
        std::ofstream config(config_path);
        require(static_cast<bool>(config), "Could not create node configuration");
        config << "1 local 127.0.0.1 " << port << '\n';
    }

    const std::string wal_path = directory.file("node-" + suffix + ".wal");
    ServerProcess server(executable, config_path, wal_path);
    server.wait_for_output("listening on");

    ScopedDescriptor client(socket(AF_INET, SOCK_STREAM, 0));
    require(client.get() >= 0, "Could not create client socket");
    timeval timeout{2, 0};
    require(setsockopt(client.get(), SOL_SOCKET, SO_RCVTIMEO, &timeout,
                       sizeof(timeout)) == 0,
            "Could not configure client receive timeout");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(port);
    require(connect(client.get(), reinterpret_cast<sockaddr*>(&address),
                    sizeof(address)) == 0,
            "Could not connect client to server");

    std::string frame;
    test_support::append_length_prefixed_frame(frame, "PUT shutdown value");
    test_support::send_all(client.get(), frame);

    const auto wal_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (std::chrono::steady_clock::now() < wal_deadline) {
        std::error_code error;
        if (std::filesystem::file_size(wal_path, error) > 0 && !error) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    std::error_code wal_error;
    require(std::filesystem::file_size(wal_path, wal_error) > 0 && !wal_error,
            "Server did not process request before shutdown");

    const char incomplete_prefix = '\0';
    require(send(client.get(), &incomplete_prefix, 1, 0) == 1,
            "Could not send incomplete request before shutdown");
    server.send_signal(signal_number);
    const int status = server.wait_for_exit();
    require(WIFEXITED(status) && WEXITSTATUS(status) == EXIT_SUCCESS,
            "Server did not exit successfully after SIGINT");
    require(server.output().find("Server state: Running -> Stopping") !=
                std::string::npos,
            "Server did not enter Stopping");
    require(server.output().find("Server state: Stopping -> Stopped") !=
                std::string::npos,
            "Server did not enter Stopped");

    require(test_support::receive_length_prefixed_frame(client.get()) == "OK",
            "Response for the in-flight request was lost during shutdown");
    char byte = 0;
    const ssize_t close_result = recv(client.get(), &byte, 1, 0);
    require(close_result == 0 || (close_result == -1 && errno == ECONNRESET),
            "Server did not close the client connection after shutdown");
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc != 2) {
        quorumkv::log(quorumkv::LogLevel::Error, "server_shutdown_test",
                      "invalid_arguments",
                      "Usage: server_shutdown_test QUORUMKV_EXECUTABLE");
        return EXIT_FAILURE;
    }

    try {
        TemporaryDirectory directory;
        test_ctrl_c_stops_server_cleanly(argv[1], directory, SIGINT, "sigint");
        test_ctrl_c_stops_server_cleanly(argv[1], directory, SIGTERM, "sigterm");
    } catch (const std::exception& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "server_shutdown_test", "failed",
                      "Server shutdown test failed: ", error.what());
        return EXIT_FAILURE;
    }

    quorumkv::log(quorumkv::LogLevel::Info, "server_shutdown_test", "passed",
                  "Server shutdown tests passed");
    return EXIT_SUCCESS;
}
