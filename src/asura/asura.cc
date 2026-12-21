#include "asura/asura.h"

#include <charconv>

namespace pain::asura {
namespace {
namespace store = proto::asura::store;

template <typename Request>
Status
create(Namespace ns, const Request& request, const proto::ObjectId& id, proto::FileType type, proto::FileInfo* info) {
    *info->mutable_file_id() = id;
    info->set_type(type);
    info->set_atime(request.atime());
    info->set_mtime(request.mtime());
    info->set_ctime(request.ctime());
    info->set_mode(request.mode());
    info->set_uid(request.uid());
    info->set_gid(request.gid());
    return ns.create(request.path(), *info);
}
} // namespace

Status Asura::execute(Namespace ns, const store::CreateFileRequest& request, store::CreateFileResponse* response) {
    return create(ns, request, request.file_id(), proto::FILE_TYPE_FILE, response->mutable_file_info());
}

Status Asura::execute(Namespace ns, const store::CreateDirRequest& request, store::CreateDirResponse* response) {
    return create(ns, request, request.dir_id(), proto::FILE_TYPE_DIRECTORY, response->mutable_file_info());
}

Status Asura::execute(Namespace ns, const store::ReadDirRequest& request, store::ReadDirResponse* response) {
    return ns.list(request.path(), response->mutable_entries());
}

Status Asura::execute(Namespace ns, const store::GetFileInfoRequest& request, store::GetFileInfoResponse* response) {
    auto status = ns.lookup(request.path(), response->mutable_file_info());
    if (status.ok() && response->file_info().type() != proto::FILE_TYPE_FILE) {
        return Status(PAIN_ERR_FAILED_PRECONDITION, "Expected a file");
    }
    return status;
}

Status Asura::load() {
    std::string value;
    auto status = _store->hget(META_KEY, APPLIED_INDEX_KEY, &value);
    if (status.error_code() == PAIN_ERR_NOT_FOUND && Namespace(*_store).empty()) {
        _applied_index = 0;
        return Status::OK();
    }
    if (!status.ok()) {
        return status;
    }
    const auto* end = value.data() + value.size();
    auto [next, ec] = std::from_chars(value.data(), end, _applied_index);
    if (ec != std::errc() || next != end || _applied_index < 0) {
        return Status(PAIN_ERR_INTERNAL, "Invalid applied index");
    }
    return Status::OK();
}

Status Asura::save_snapshot(std::string_view path, std::vector<std::string>* files) {
    return _store->check_point(path.data(), files);
}

Status Asura::load_snapshot(std::string_view path) {
    auto status = _store->recover(path.data());
    return status.ok() ? load() : status;
}

} // namespace pain::asura
