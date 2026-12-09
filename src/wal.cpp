#include "quorumkv/wal.h"

#include <array>
#include <cerrno>
#include <cstring>
#include <limits>
#include <string>
#include <sys/stat.h>
#include <sys/file.h>
#include <fcntl.h>
#include <unistd.h>

namespace quorumkv {
namespace {

constexpr std::size_t header_size = 20;
constexpr std::array<unsigned char, 4> magic{'Q', 'W', 'A', 'L'};
constexpr std::uint16_t format_version = 1;

void put_u16(std::string& output, std::uint16_t value) {
    output.push_back(static_cast<char>((value >> 8) & 0xff));
    output.push_back(static_cast<char>(value & 0xff));
}

void put_u32(std::string& output, std::uint32_t value) {
    output.push_back(static_cast<char>((value >> 24) & 0xff));
    output.push_back(static_cast<char>((value >> 16) & 0xff));
    output.push_back(static_cast<char>((value >> 8) & 0xff));
    output.push_back(static_cast<char>(value & 0xff));
}

std::uint16_t get_u16(const char* input) {
    const auto* bytes = reinterpret_cast<const unsigned char*>(input);
    return static_cast<std::uint16_t>((static_cast<std::uint16_t>(bytes[0]) << 8) |
                                      bytes[1]);
}

std::uint32_t get_u32(const char* input) {
    const auto* bytes = reinterpret_cast<const unsigned char*>(input);
    return (static_cast<std::uint32_t>(bytes[0]) << 24) |
           (static_cast<std::uint32_t>(bytes[1]) << 16) |
           (static_cast<std::uint32_t>(bytes[2]) << 8) |
           static_cast<std::uint32_t>(bytes[3]);
}

std::uint32_t checksum(WalOperation operation, const std::string& key,
                       const std::string& value) {
    std::uint32_t result = 2166136261u;
    const auto mix = [&result](unsigned char byte) {
        result = (result ^ byte) * 16777619u;
    };
    mix(static_cast<unsigned char>(operation));
    for (int shift = 24; shift >= 0; shift -= 8) {
        mix(static_cast<unsigned char>((key.size() >> shift) & 0xff));
    }
    for (int shift = 24; shift >= 0; shift -= 8) {
        mix(static_cast<unsigned char>((value.size() >> shift) & 0xff));
    }
    for (const unsigned char byte : key) {
        mix(byte);
    }
    for (const unsigned char byte : value) {
        mix(byte);
    }
    return result;
}

bool read_at(int fd, char* buffer, std::size_t size, off_t offset,
             std::size_t& bytes_read) {
    bytes_read = 0;
    while (bytes_read < size) {
        const ssize_t result =
            pread(fd, buffer + bytes_read, size - bytes_read,
                  offset + static_cast<off_t>(bytes_read));
        if (result > 0) {
            bytes_read += static_cast<std::size_t>(result);
            continue;
        }
        if (result == 0) {
            return true;
        }
        if (errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

std::string system_error(const std::string& action) {
    return action + ": " + std::strerror(errno);
}

}  // namespace

Wal::Wal(const std::string& path) : fd_(open(path.c_str(), O_RDWR | O_CREAT, 0644)) {
    if (fd_ == -1) {
        throw WalError(system_error("Could not open WAL file"));
    }
    if (flock(fd_, LOCK_EX | LOCK_NB) == -1) {
        const std::string error = system_error("Could not lock WAL file");
        close(fd_);
        fd_ = -1;
        throw WalError(error);
    }
}

Wal::~Wal() {
    if (fd_ != -1) {
        close(fd_);
    }
}

std::vector<WalRecord> Wal::replay() {
    struct stat file_status {};
    if (fstat(fd_, &file_status) == -1) {
        throw WalError(system_error("Could not inspect WAL file"));
    }

    std::vector<WalRecord> records;
    off_t offset = 0;
    while (offset < file_status.st_size) {
        std::array<char, header_size> header{};
        std::size_t bytes_read = 0;
        if (!read_at(fd_, header.data(), header.size(), offset, bytes_read)) {
            throw WalError(system_error("Could not read WAL header"));
        }
        if (bytes_read < header.size()) {
            break;
        }

        for (std::size_t i = 0; i < magic.size(); ++i) {
            if (static_cast<unsigned char>(header[i]) != magic[i]) {
                throw WalError("Invalid WAL record magic");
            }
        }
        if (get_u16(header.data() + 4) != format_version) {
            throw WalError("Unsupported WAL format version");
        }
        const auto operation =
            static_cast<WalOperation>(static_cast<unsigned char>(header[6]));
        if (operation != WalOperation::PUT && operation != WalOperation::DELETE) {
            throw WalError("Invalid WAL operation");
        }
        if (header[7] != 0) {
            throw WalError("Invalid WAL record flags");
        }

        const std::uint32_t key_size = get_u32(header.data() + 8);
        const std::uint32_t value_size = get_u32(header.data() + 12);
        const std::uint32_t expected_checksum = get_u32(header.data() + 16);
        if (operation == WalOperation::DELETE && value_size != 0) {
            throw WalError("Invalid WAL DELETE record");
        }
        const auto body_size = static_cast<std::uint64_t>(key_size) + value_size;
        const auto remaining =
            static_cast<std::uint64_t>(file_status.st_size - offset - header_size);
        if (body_size > remaining) {
            break;
        }

        std::string body(static_cast<std::size_t>(body_size), '\0');
        if (!read_at(fd_, body.data(), body.size(), offset + header_size, bytes_read)) {
            throw WalError(system_error("Could not read WAL record"));
        }
        if (bytes_read != body.size()) {
            break;
        }

        const std::string key = body.substr(0, key_size);
        const std::string value = body.substr(key_size, value_size);
        if (checksum(operation, key, value) != expected_checksum) {
            throw WalError("WAL record checksum mismatch");
        }
        records.push_back({operation, key, value});
        offset += static_cast<off_t>(header_size + body_size);
    }

    if (offset != file_status.st_size) {
        if (ftruncate(fd_, offset) == -1) {
            throw WalError(system_error("Could not truncate incomplete WAL tail"));
        }
        if (fsync(fd_) == -1) {
            throw WalError(system_error("Could not sync recovered WAL"));
        }
    }
    if (lseek(fd_, 0, SEEK_END) == -1) {
        throw WalError(system_error("Could not seek to end of WAL"));
    }
    return records;
}

void Wal::append(WalOperation operation, const std::string& key,
                 const std::string& value) {
    if (failed_) {
        throw WalError("WAL is unavailable after a previous write failure");
    }
    if (key.size() > std::numeric_limits<std::uint32_t>::max() ||
        value.size() > std::numeric_limits<std::uint32_t>::max()) {
        throw WalError("WAL record exceeds the supported size");
    }
    if (operation != WalOperation::PUT && operation != WalOperation::DELETE) {
        throw WalError("Invalid WAL operation");
    }
    if (operation == WalOperation::DELETE && !value.empty()) {
        throw WalError("DELETE WAL record cannot contain a value");
    }

    std::string record;
    record.reserve(header_size + key.size() + value.size());
    for (const unsigned char byte : magic) {
        record.push_back(static_cast<char>(byte));
    }
    put_u16(record, format_version);
    record.push_back(static_cast<char>(operation));
    record.push_back('\0');
    put_u32(record, static_cast<std::uint32_t>(key.size()));
    put_u32(record, static_cast<std::uint32_t>(value.size()));
    put_u32(record, checksum(operation, key, value));
    record.append(key);
    record.append(value);

    std::size_t written = 0;
    while (written < record.size()) {
        const ssize_t result = write(fd_, record.data() + written, record.size() - written);
        if (result > 0) {
            written += static_cast<std::size_t>(result);
            continue;
        }
        if (result == -1 && errno == EINTR) {
            continue;
        }
        if (result == 0) {
            errno = EIO;
        }
        failed_ = true;
        throw WalError(system_error("Could not append WAL record"));
    }
    if (fsync(fd_) == -1) {
        failed_ = true;
        throw WalError(system_error("Could not sync WAL record"));
    }
}

}  // namespace quorumkv