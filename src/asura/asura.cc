#include "asura/asura.h"

#include <charconv>

namespace pain::asura {
namespace {
namespace store = proto::asura::store;

template <typename Request>
common::ApplyResult create(Namespace ns, const Request& request, proto::FileType type, proto::FileInfo* info) {
    info->set_type(type);
    info->set_atime(request.atime());
    info->set_mtime(request.mtime());
    info->set_ctime(request.ctime());
    info->set_mode(request.mode());
    info->set_uid(request.uid());
    info->set_gid(request.gid());
    return ns.create(request.path(), info);
}
} // namespace

common::ApplyResult
Asura::execute(Namespace ns, const store::CreateFileRequest& request, store::CreateFileResponse* response) {
    return create(ns, request, proto::FILE_TYPE_FILE, response->mutable_file_info());
}

common::ApplyResult
Asura::execute(Namespace ns, const store::CreateDirRequest& request, store::CreateDirResponse* response) {
    return create(ns, request, proto::FILE_TYPE_DIRECTORY, response->mutable_file_info());
}

common::ApplyResult
Asura::execute(Namespace ns, const store::ReadDirRequest& request, store::ReadDirResponse* response) {
    return {ns.list(request.path(), response->mutable_entries())};
}

common::ApplyResult
Asura::execute(Namespace ns, const store::GetFileInfoRequest& request, store::GetFileInfoResponse* response) {
    auto status = ns.lookup(request.path(), response->mutable_file_info());
    if (status.ok() && response->file_info().type() != proto::FILE_TYPE_FILE) {
        return {Status(PAIN_ERR_FAILED_PRECONDITION, "Expected a file")};
    }
    return {status};
}

common::ApplyResult Asura::execute(Namespace ns, const store::RemoveFileRequest& request, store::RemoveFileResponse*) {
    return ns.remove(request.path());
}

Status Asura::load() {
    std::string value;
    auto status = _store->hget(META_KEY, APPLIED_INDEX_KEY, &value);
    Namespace ns(*_store, _partition);
    uint64_t last = 0;
    auto sequence = ns.last_sequence(&last);
    if (status.error_code() == PAIN_ERR_NOT_FOUND && sequence.error_code() == PAIN_ERR_NOT_FOUND && ns.empty()) {
        _applied_index = 0;
        return Status::OK();
    }
    if (!status.ok()) {
        return status;
    }
    if (!sequence.ok()) {
        return sequence.error_code() == PAIN_ERR_NOT_FOUND ? Status(PAIN_ERR_INTERNAL, "Missing file sequence") :
                                                             sequence;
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
