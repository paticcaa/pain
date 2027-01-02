#pragma once

#include "pain/proto/common.pb.h"
#include "common/cluster/range.h"
#include "common/rsm/apply_result.h"
#include "common/store.h"

namespace pain::asura {

// One partition owns the full path index and all corresponding file metadata.
// Mutations run inside the caller's Raft apply transaction.
class Namespace {
public:
    Namespace(common::Store& store, common::PartitionKey partition) : _store(store), _partition(partition) {}

    static Status last_sequence(const common::Store& store, common::PartitionKey partition, uint64_t* sequence);
    static bool empty(const common::Store& store);
    static Status read_file(const common::Store& store, const proto::FileID& id, proto::FileInfo* info);

    common::ApplyResult create(std::string_view path, proto::FileInfo* info);
    Status lookup(std::string_view path, proto::FileInfo* info) const;
    common::ApplyResult load_file(const proto::FileID& id, proto::FileInfo* info) const;
    common::ApplyResult save_file(const proto::FileInfo& info);
    common::ApplyResult remove(std::string_view path);
    Status list(std::string_view path, google::protobuf::RepeatedPtrField<proto::DirEntry>* entries) const;

private:
    Status find(std::string_view path, proto::DirEntry* entry) const;
    Status decode_entry(std::string_view bytes, proto::DirEntry* entry) const;
    common::Store& _store;
    common::PartitionKey _partition;
};

} // namespace pain::asura
