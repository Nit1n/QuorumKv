#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

namespace quorumkv {

class WalError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

enum class WalOperation : std::uint8_t {
    PUT = 1,
    DELETE = 2
};

struct WalRecord {
    WalOperation operation;
    std::string key;
    std::string value;
};

class Wal {
public:
    explicit Wal(const std::string& path);
    ~Wal();

    Wal(const Wal&) = delete;
    Wal& operator=(const Wal&) = delete;
    Wal(Wal&&) = delete;
    Wal& operator=(Wal&&) = delete;

    std::vector<WalRecord> replay();
    void append(WalOperation operation, const std::string& key,
                const std::string& value = {});

private:
    int fd_;
    bool failed_ = false;
};

}  // namespace quorumkv
