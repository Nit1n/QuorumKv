#include "quorumkv/storage.h"

Storage::Storage(const std::string& wal_path) : wal_(wal_path) {
    for (const quorumkv::WalRecord& record : wal_.replay()) {
        if (record.operation == quorumkv::WalOperation::PUT) {
            data_[record.key] = record.value;
        } else {
            data_.erase(record.key);
        }
    }
}

void Storage::put(const std::string& key, const std::string& value) {
    wal_.append(quorumkv::WalOperation::PUT, key, value);
    data_[key] = value;
}

bool Storage::get(const std::string& key, std::string& value) const {
    auto it = data_.find(key);
    if (it != data_.end()) {
        value = it->second;
        return true;
    }
    return false;
}

bool Storage::erase(const std::string& key) {
    const auto it = data_.find(key);
    if (it == data_.end()) {
        return false;
    }
    wal_.append(quorumkv::WalOperation::DELETE, key);
    data_.erase(it);
    return true;
}