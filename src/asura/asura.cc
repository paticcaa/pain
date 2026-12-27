#include "asura/asura.h"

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

Status Asura::validate_state(const common::Store& store) const {
    uint64_t last = 0;
    return Namespace::last_sequence(store, _partition, &last);
}

} // namespace pain::asura
