#include "asura/namespace.h"

#include <pain/status.h>
#include "common/object_id_util.h"

namespace pain::asura {
namespace {
constexpr std::string_view kPathIndex = "paths";
constexpr std::string_view kFileInfo = "file_info";
constexpr std::string_view kLastFileId = "last_file_id";
} // namespace

Status Namespace::find(std::string_view path, proto::DirEntry* entry) const {
    std::string bytes;
    auto status = _store.hget(kPathIndex, path, &bytes);
    if (status.error_code() == PAIN_ERR_NOT_FOUND) {
        return Status(PAIN_ERR_NOT_FOUND, fmt::format("Path '{}' does not exist", path));
    }
    if (!status.ok()) {
        return status;
    }
    return decode_entry(bytes, entry);
}

Status Namespace::decode_entry(std::string_view bytes, proto::DirEntry* entry) const {
    if (!entry->ParseFromString(bytes) || !entry->has_file_id()) {
        return Status(PAIN_ERR_INTERNAL, "Invalid path entry");
    }
    FileID id;
    auto status = common::from_proto(entry->file_id(), &id);
    if (!status.ok()) {
        return status;
    }
    // A split changes the serving partition, never the file's creation ID.
    if (id.cluster_id() != _partition.cluster_id || id.pool_id() != _partition.pool_id) {
        return Status(PAIN_ERR_INTERNAL, "Path entry belongs to a different pool");
    }
    return Status::OK();
}

Status Namespace::last_sequence(const common::Store& store, common::PartitionKey partition, uint64_t* sequence) {
    std::string bytes;
    auto status = store.hget("meta", kLastFileId, &bytes);
    if (status.error_code() == PAIN_ERR_NOT_FOUND && (!empty(store) || store.hgetall("meta")->valid())) {
        return Status(PAIN_ERR_INTERNAL, "Missing file sequence in a nonempty partition");
    }
    if (!status.ok()) {
        return status;
    }
    proto::FileID record;
    FileID id;
    if (!record.ParseFromString(bytes)) {
        return Status(PAIN_ERR_INTERNAL, "Invalid file sequence record");
    }
    status = common::from_proto(record, &id);
    if (!status.ok()) {
        return status;
    }
    if (common::PartitionKey{id.cluster_id(), id.pool_id(), id.partition_id()} != partition) {
        return Status(PAIN_ERR_INTERNAL, "File sequence belongs to another partition");
    }
    *sequence = id.local_seq();
    return Status::OK();
}

common::ApplyResult Namespace::create(std::string_view path, proto::FileInfo* info) {
    if (path == "/") {
        return {Status(PAIN_ERR_FAILED_PRECONDITION, "Cannot create the root path")};
    }
    proto::DirEntry entry;
    auto status = find(path, &entry);
    if (status.ok()) {
        return {Status(PAIN_ERR_ALREADY_EXISTS, fmt::format("Path '{}' already exists", path))};
    }
    if (status.error_code() != PAIN_ERR_NOT_FOUND) {
        return {status, true};
    }

    // This write, the two indexes and the Raft applied index share the
    // caller's transaction. A deletion never rolls the sequence back.
    uint64_t last = 0;
    status = last_sequence(_store, _partition, &last);
    if (!status.ok() && status.error_code() != PAIN_ERR_NOT_FOUND) {
        return {status, true};
    }
    FileID id;
    status = FileID::make(_partition.cluster_id, _partition.pool_id, _partition.partition_id, last + 1, &id);
    if (!status.ok()) {
        return {status, status.error_code() != PAIN_ERR_RESOURCE_EXHAUSTED};
    }
    common::to_proto(id, info->mutable_file_id());
    *entry.mutable_file_id() = info->file_id();
    entry.set_type(info->type());
    status = _store.hset("meta", kLastFileId, entry.file_id().SerializeAsString());
    if (status.ok()) {
        status = _store.hset(kPathIndex, path, entry.SerializeAsString());
    }
    if (status.ok()) {
        return save_file(*info);
    }
    return common::ApplyResult::storage(status);
}

Status Namespace::lookup(std::string_view path, proto::FileInfo* info) const {
    proto::DirEntry entry;
    auto status = find(path, &entry);
    if (!status.ok()) {
        return status;
    }
    status = read_file(_store, entry.file_id(), info);
    if (status.error_code() == PAIN_ERR_NOT_FOUND) {
        return Status(PAIN_ERR_INTERNAL, fmt::format("Missing file metadata for path '{}'", path));
    }
    return status;
}

Status Namespace::read_file(const common::Store& store, const proto::FileID& id, proto::FileInfo* info) {
    std::string bytes;
    auto status = store.hget(kFileInfo, id.value(), &bytes);
    if (!status.ok()) {
        return status;
    }
    if (!info->ParseFromString(bytes) || info->file_id().value() != id.value() ||
        info->file_id().version() != id.version()) {
        return Status(PAIN_ERR_INTERNAL, "Invalid file metadata");
    }
    return Status::OK();
}

common::ApplyResult Namespace::load_file(const proto::FileID& id, proto::FileInfo* info) const {
    auto status = read_file(_store, id, info);
    return {status, !status.ok() && status.error_code() != PAIN_ERR_NOT_FOUND};
}

common::ApplyResult Namespace::save_file(const proto::FileInfo& info) {
    return common::ApplyResult::storage(_store.hset(kFileInfo, info.file_id().value(), info.SerializeAsString()));
}

common::ApplyResult Namespace::remove(std::string_view path) {
    proto::DirEntry entry;
    auto status = find(path, &entry);
    if (!status.ok()) {
        return {status, status.error_code() != PAIN_ERR_NOT_FOUND};
    }
    status = _store.hdel(kPathIndex, path);
    if (status.ok()) {
        status = _store.hdel(kFileInfo, entry.file_id().value());
    }
    return common::ApplyResult::storage(status);
}

Status Namespace::list(std::string_view path, google::protobuf::RepeatedPtrField<proto::DirEntry>* entries) const {
    std::string prefix(path);
    if (!prefix.ends_with('/')) {
        prefix += '/';
    }
    for (auto it = _store.hgetall(kPathIndex, prefix); it->valid(); it->next()) {
        auto name = it->field().substr(prefix.size());
        if (name.contains('/')) {
            continue;
        }
        auto* entry = entries->Add();
        auto status = decode_entry(it->value(), entry);
        if (!status.ok()) {
            return status;
        }
        entry->set_name(name);
    }
    return Status::OK();
}

bool Namespace::empty(const common::Store& store) {
    return !store.hgetall(kPathIndex)->valid() && !store.hgetall(kFileInfo)->valid();
}

} // namespace pain::asura
