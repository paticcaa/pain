#pragma once

#include "pain/proto/common.pb.h"
#include "common/store.h"

namespace pain::asura {

// One partition owns the full path index and all corresponding file metadata.
// Mutations run inside the caller's Raft apply transaction.
class Namespace {
public:
    explicit Namespace(common::Store& store) : _store(store) {}

    Status create(std::string_view path, const proto::FileInfo& info);
    Status lookup(std::string_view path, proto::FileInfo* info) const;
    Status remove(std::string_view path);
    Status list(std::string_view path, google::protobuf::RepeatedPtrField<proto::DirEntry>* entries) const;
    bool empty() const;

private:
    Status find(std::string_view path, proto::DirEntry* entry) const;
    common::Store& _store;
};

} // namespace pain::asura
