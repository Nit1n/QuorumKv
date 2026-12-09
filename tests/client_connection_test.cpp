#include "quorumkv/client_connection.h"
#include "quorumkv/file_descriptor.h"
#include "quorumkv/logging.h"
#include "quorumkv/request_handler.h"
#include "quorumkv/storage.h"
#include "test_support.h"

#include <arpa/inet.h>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <stdexcept>
#include <string>
#include <sys/event.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#include <vector>

namespace {

class TemporaryWalFile {
public:
    TemporaryWalFile() {
        std::string pattern = "/tmp/quorumkv-client-connection-test-XXXXXX";
        std::vector<char> path(pattern.begin(), pattern.end());
        path.push_back('\0');

        const int fd = mkstemp(path.data());
        if (fd == -1) {
            throw std::runtime_error("Could not create temporary WAL file");
        }
        if (close(fd) == -1) {
            unlink(path.data());
            throw std::runtime_error("Could not close temporary WAL file");
        }
        path_ = path.data();
    }

    ~TemporaryWalFile() {
        if (!path_.empty()) {
            unlink(path_.c_str());
        }
    }

    const std::string& path() const {
        return path_;
    }

private:
    std::string path_;
};

void require(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

/* Verifies one client connection can process sequential PUT, GET, and HEALTH frames. */
void test_persistent_client_connection_handles_multiple_requests() {
    TemporaryWalFile wal_file;
    Storage storage(wal_file.path());
    quorumkv::RequestHandler request_handler(storage);
    constexpr auto request_timeout = std::chrono::seconds(30);
    quorumkv::ClientConnection client_connections(64 * 1024, request_timeout);
    quorumkv::FileDescriptor queue_fd(kqueue());
    require(static_cast<bool>(queue_fd), "Could not create kqueue");

    test_support::LoopbackListener listener;
    const int listener_flags = fcntl(listener.fd(), F_GETFL, 0);
    require(listener_flags != -1 &&
                fcntl(listener.fd(), F_SETFL, listener_flags | O_NONBLOCK) != -1,
            "Could not make listening socket nonblocking");
    struct kevent listener_change;
    EV_SET(&listener_change, static_cast<uintptr_t>(listener.fd()), EVFILT_READ,
           EV_ADD | EV_ENABLE, 0, 0, nullptr);
    require(kevent(queue_fd.get(), &listener_change, 1, nullptr, 0, nullptr) == 0,
            "Could not register test listener with kqueue");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(listener.port());

    quorumkv::FileDescriptor client_fd(socket(AF_INET, SOCK_STREAM, 0));
    require(static_cast<bool>(client_fd), "Could not create test client socket");
    timeval receive_timeout{3, 0};
    require(setsockopt(client_fd.get(), SOL_SOCKET, SO_RCVTIMEO, &receive_timeout,
                       sizeof(receive_timeout)) == 0,
            "Could not set test client receive timeout");
    require(connect(client_fd.get(), reinterpret_cast<sockaddr*>(&address),
                    sizeof(address)) == 0,
            "Could not connect test client");

    struct kevent listener_event;
    timespec accept_timeout{1, 0};
    require(kevent(queue_fd.get(), nullptr, 0, &listener_event, 1,
                   &accept_timeout) == 1 &&
                static_cast<int>(listener_event.ident) == listener.fd(),
            "Test listener did not become readable");
    client_connections.accept_connections(queue_fd.get(), listener.fd());
    EV_SET(&listener_change, static_cast<uintptr_t>(listener.fd()), EVFILT_READ,
           EV_DELETE, 0, 0, nullptr);
    require(kevent(queue_fd.get(), &listener_change, 1, nullptr, 0, nullptr) == 0,
            "Could not unregister test listener from kqueue");
    const auto receive_response = [&]() {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (std::chrono::steady_clock::now() < deadline) {
            struct kevent events[8];
            timespec timeout{0, 100'000'000};
            const int event_count =
                kevent(queue_fd.get(), nullptr, 0, events, 8, &timeout);
            require(event_count >= 0, "Could not wait for client socket events");
            client_connections.expire_stalled_connections(queue_fd.get());
            for (int i = 0; i < event_count; ++i) {
                const int fd = static_cast<int>(events[i].ident);
                if (client_connections.handles_event(fd)) {
                    client_connections.handle_event(
                        queue_fd.get(), fd, events[i].filter, events[i].flags,
                        events[i].data, request_handler);
                }
            }

            timeval poll_timeout{0, 0};
            fd_set readable;
            FD_ZERO(&readable);
            FD_SET(client_fd.get(), &readable);
            const int ready =
                select(client_fd.get() + 1, &readable, nullptr, nullptr, &poll_timeout);
            if (ready > 0) {
                return test_support::receive_length_prefixed_frame(client_fd.get());
            }
        }
        throw std::runtime_error("Timed out waiting for a framed response");
    };

    std::string request;
    test_support::append_length_prefixed_frame(request, "PUT greeting hello");
    test_support::send_all(client_fd.get(), request);
    require(receive_response() == "OK", "PUT response was incorrect");

    request.clear();
    test_support::append_length_prefixed_frame(request, "GET greeting");
    test_support::send_all(client_fd.get(), request);
    require(receive_response() == "OK hello", "GET response was incorrect");

    request.clear();
    test_support::append_length_prefixed_frame(request, "HEALTH");
    test_support::send_all(client_fd.get(), request);
    require(receive_response() == "OK HEALTHY",
            "HEALTH response was incorrect");

}

}  // namespace

int main() {
    try {
        test_persistent_client_connection_handles_multiple_requests();
        quorumkv::log(quorumkv::LogLevel::Info, "client_connection_test", "passed",
                      "Client connection tests passed");
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "client_connection_test", "failed",
                      "Client connection test failed: ", error.what());
        return EXIT_FAILURE;
    }
}
