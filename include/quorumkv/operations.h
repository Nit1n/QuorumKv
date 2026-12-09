#pragma once

#include "quorumkv/protocol.h"
#include "quorumkv/storage.h"

namespace quorumkv {

class Operations {
public:
    virtual ~Operations() = default;
    virtual Response execute(const Request& request) const = 0;

protected:
    explicit Operations(Storage& storage);

    Storage& storage_;
};

class GetOperation final : public Operations {
public:
    explicit GetOperation(Storage& storage);

    Response execute(const Request& request) const override;
};

class PutOperation final : public Operations {
public:
    explicit PutOperation(Storage& storage);

    Response execute(const Request& request) const override;
};

class DeleteOperation final : public Operations {
public:
    explicit DeleteOperation(Storage& storage);

    Response execute(const Request& request) const override;
};

}  // namespace quorumkv
