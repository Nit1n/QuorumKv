#include "quorumkv/storage.h"
#include "quorumkv/logging.h"

#include <cstdlib>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <vector>

namespace {

class TemporaryWalFile {
public:
    TemporaryWalFile() {
        std::string pattern = "/tmp/quorumkv-storage-test-XXXXXX";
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

/* Verifies CRUD behavior, exclusive WAL locking, and persistence across reopen. */
void test_storage_crud_persistence_and_wal_lock() {
    TemporaryWalFile wal_file;
    {
        Storage storage(wal_file.path());

        std::string value;
        // Missing keys cannot be read or deleted.
        require(!storage.get("missing", value),
                "get should report a missing key");
        require(!storage.erase("missing"),
                "erase should report a missing key");

        // PUT creates a key, and a later PUT replaces its value.
        storage.put("greeting", "hello");
        require(storage.get("greeting", value) && value == "hello",
                "get should return a value written by put");

        storage.put("greeting", "welcome");
        require(storage.get("greeting", value) && value == "welcome",
                "put should replace an existing value");

        // The WAL lock rejects a second Storage without affecting the first.
        bool lock_rejected = false;
        try {
            Storage second_storage(wal_file.path());
        } catch (const quorumkv::WalError& error) {
            lock_rejected =
                std::string(error.what()).find("Could not lock WAL file") !=
                std::string::npos;
        }
        require(lock_rejected,
                "a second Storage should fail while the WAL is locked");

        require(storage.get("greeting", value) && value == "welcome",
                "the first Storage should remain usable after lock contention");

        // DELETE removes the key from the current Storage instance.
        require(storage.erase("greeting"),
                "erase should remove an existing key");
        require(!storage.get("greeting", value),
                "get should report a deleted key as missing");
    }

    {
        Storage reopened_storage(wal_file.path());
        std::string value;

        // Replaying the WAL restores the prior deletion.
        require(!reopened_storage.get("greeting", value),
                "deletion should persist after reopening Storage");

        // A live Storage still owns the exclusive WAL lock after reopening.
        reopened_storage.put("persistent", "value");

        bool lock_rejected = false;
        try {
            Storage second_storage(wal_file.path());
        } catch (const quorumkv::WalError& error) {
            lock_rejected =
                std::string(error.what()).find("Could not lock WAL file") !=
                std::string::npos;
        }
        require(lock_rejected,
                "a second Storage should fail while the reopened WAL is locked");
    }

    Storage reopened_again(wal_file.path());
    std::string value;

    // Replaying the WAL restores a value written by the previous instance.
    require(reopened_again.get("persistent", value) && value == "value",
            "put should persist across Storage instances");
}

}  // namespace

int main() {
    try {
        test_storage_crud_persistence_and_wal_lock();
    } catch (const std::exception& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "storage_test", "failed",
                      "Storage test failed: ", error.what());
        return EXIT_FAILURE;
    }

    quorumkv::log(quorumkv::LogLevel::Info, "storage_test", "passed",
                  "Storage tests passed");
    return EXIT_SUCCESS;
}
