#pragma once

#include "quorumkv/wal.h"

#include <string>
#include <unordered_map>

class Storage {
public:
    explicit Storage(const std::string& wal_path = "quorumkv.wal");

    void put(const std::string& key, const std::string& value);
    bool get(const std::string& key, std::string& value) const;
    bool erase(const std::string& key);

private:
    quorumkv::Wal wal_;
    std::unordered_map<std::string, std::string> data_;
};
