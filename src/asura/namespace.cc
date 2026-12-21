#include "asura/namespace.h"

#include <pain/status.h>
#include "common/object_id_util.h"

namespace pain::asura {
namespace {
constexpr std::string_view PATH_INDEX = "paths";
constexpr std::string_view FILE_INFO = "file_info";
} // namespace

Status Namespace::find(std::string_view path, proto::DirEntry* entry) const {
    std::string bytes;
    auto status = _store.hget(PATH_INDEX, path, &bytes);
    if (status.error_code() == PAIN_ERR_NOT_FOUND) {
        return Status(PAIN_ERR_NOT_FOUND, fmt::format("Path '{}' does not exist", path));
    }
    if (!status.ok()) {
        return status;
    }
    if (!entry->ParseFromString(bytes) || !entry->has_file_id()) {
        return Status(PAIN_ERR_INTERNAL, "Invalid path entry");
    }
    return Status::OK();
}

Status Namespace::create(std::string_view path, const proto::FileInfo& info) {
    if (path == "/") {
        return Status(PAIN_ERR_FAILED_PRECONDITION, "Cannot create the root path");
    }
    proto::DirEntry entry;
    auto status = find(path, &entry);
    if (status.ok()) {
        return Status(PAIN_ERR_ALREADY_EXISTS, fmt::format("Path '{}' already exists", path));
    }
    if (status.error_code() != PAIN_ERR_NOT_FOUND) {
        return status;
    }

    *entry.mutable_file_id() = info.file_id();
    entry.set_type(info.type());
    status = _store.hset(PATH_INDEX, path, entry.SerializeAsString());
    if (!status.ok()) {
        return status;
    }
    return _store.hset(FILE_INFO, common::from_proto(info.file_id()).str(), info.SerializeAsString());
}

Status Namespace::lookup(std::string_view path, proto::FileInfo* info) const {
    proto::DirEntry entry;
    auto status = find(path, &entry);
    if (!status.ok()) {
        return status;
    }
    std::string bytes;
    status = _store.hget(FILE_INFO, common::from_proto(entry.file_id()).str(), &bytes);
    if (status.error_code() == PAIN_ERR_NOT_FOUND) {
        return Status(PAIN_ERR_INTERNAL, fmt::format("Missing file metadata for path '{}'", path));
    }
    if (!status.ok()) {
        return status;
    }
    if (!info->ParseFromString(bytes) || !info->has_file_id()) {
        return Status(PAIN_ERR_INTERNAL, "Invalid file metadata");
    }
    return Status::OK();
}

Status Namespace::remove(std::string_view path) {
    proto::DirEntry entry;
    auto status = find(path, &entry);
    if (!status.ok()) {
        return status;
    }
    status = _store.hdel(PATH_INDEX, path);
    if (!status.ok()) {
        return status;
    }
    return _store.hdel(FILE_INFO, common::from_proto(entry.file_id()).str());
}

Status Namespace::list(std::string_view path, google::protobuf::RepeatedPtrField<proto::DirEntry>* entries) const {
    std::string prefix(path);
    if (!prefix.ends_with('/')) {
        prefix += '/';
    }
    for (auto it = _store.hgetall(PATH_INDEX, prefix); it->valid(); it->next()) {
        auto name = it->field().substr(prefix.size());
        if (name.contains('/')) {
            continue;
        }
        auto* entry = entries->Add();
        if (!entry->ParseFromString(it->value()) || !entry->has_file_id()) {
            return Status(PAIN_ERR_INTERNAL, "Invalid path entry");
        }
        entry->set_name(name);
    }
    return Status::OK();
}

bool Namespace::empty() const {
    return !_store.hgetall(PATH_INDEX)->valid() && !_store.hgetall(FILE_INFO)->valid();
}

} // namespace pain::asura
