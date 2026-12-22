#include "asura/asura_service_impl.h"
#include <brpc/closure_guard.h>

#include <pain/base/macro.h>
#include <sys/stat.h>
#include "pain/proto/asura_store.pb.h"
#include "asura/asura.h"
#include "asura/bridge.h"
#include "common/open_options.h"
#include "common/rpc_status.h"

#define ASURA_SERVICE_METHOD(name)                                                                                     \
    void AsuraServiceImpl::name(::google::protobuf::RpcController* controller,                                         \
                                [[maybe_unused]] const pain::proto::asura::name##Request* request,                     \
                                [[maybe_unused]] pain::proto::asura::name##Response* response,                         \
                                ::google::protobuf::Closure* done)

namespace pain::asura {

namespace {
namespace store = proto::asura::store;

template <typename Request, typename Operation>
void dispatch(PartitionManager& partitions, const Request& request, brpc::Controller* controller, Operation operation) {
    common::RsmPtr rsm;
    const common::PartitionKey key{request.cluster_id(), request.pool_id(), request.partition_id()};
    auto status = partitions.lookup(key, request.path(), &rsm);
    if (status.ok()) {
        status = operation(rsm);
    }
    common::set_rpc_status(controller, status);
}

template <typename Request>
void init_entry(Request* entry, const std::string& path, uint32_t mode) {
    const auto now = butil::gettimeofday_us();
    entry->set_path(path);
    entry->set_mode(mode);
    entry->set_atime(now);
    entry->set_mtime(now);
    entry->set_ctime(now);
}
} // namespace

ASURA_SERVICE_METHOD(OpenFile) {
    brpc::ClosureGuard done_guard(done);
    DEFINE_SPAN("asura", span, controller);
    dispatch(_partitions, *request, cntl, [&](const common::RsmPtr& rsm) {
        const auto& options = request->options();
        if (auto status = common::validate_open_options(options); !status.ok()) {
            return status;
        }
        if (options.mode() == proto::asura::OPEN_MODE_CREATE) {
            if (common::has_storage_options(options)) {
                return Status(PAIN_ERR_UNIMPLEMENTED, "File placement is not implemented");
            }
            store::CreateFileRequest create;
            store::CreateFileResponse result;
            init_entry(&create, request->path(), DEFFILEMODE);
            auto status = bridge<Asura, OpType::kCreateFile>(Asura::kOpVersion, rsm, create, &result).get();
            if (status.ok()) {
                response->mutable_file_info()->Swap(result.mutable_file_info());
            }
            return status;
        }
        store::GetFileInfoRequest lookup;
        store::GetFileInfoResponse result;
        lookup.set_path(request->path());
        auto status = bridge<Asura, OpType::kGetFileInfo>(Asura::kOpVersion, rsm, lookup, &result).get();
        if (status.ok()) {
            response->mutable_file_info()->Swap(result.mutable_file_info());
        }
        return status;
    });
}

ASURA_SERVICE_METHOD(Mkdir) {
    brpc::ClosureGuard done_guard(done);
    DEFINE_SPAN("asura", span, controller);
    dispatch(_partitions, *request, cntl, [&](const common::RsmPtr& rsm) {
        store::CreateDirRequest create;
        store::CreateDirResponse result;
        init_entry(&create, request->path(), ACCESSPERMS);
        auto status = bridge<Asura, OpType::kCreateDir>(Asura::kOpVersion, rsm, create, &result).get();
        if (status.ok()) {
            response->mutable_file_info()->Swap(result.mutable_file_info());
        }
        return status;
    });
}

ASURA_SERVICE_METHOD(ReadDir) {
    brpc::ClosureGuard done_guard(done);
    DEFINE_SPAN("asura", span, controller);
    dispatch(_partitions, *request, cntl, [&](const common::RsmPtr& rsm) {
        store::ReadDirRequest read;
        store::ReadDirResponse result;
        read.set_path(request->path());
        auto status = bridge<Asura, OpType::kReadDir>(Asura::kOpVersion, rsm, read, &result).get();
        if (status.ok()) {
            response->mutable_entries()->Swap(result.mutable_entries());
        }
        return status;
    });
}

ASURA_SERVICE_METHOD(RemoveFile) {
    brpc::ClosureGuard done_guard(done);
    DEFINE_SPAN("asura", span, controller);
    dispatch(_partitions, *request, cntl, [&](const common::RsmPtr& rsm) {
        store::RemoveFileRequest remove;
        store::RemoveFileResponse result;
        remove.set_path(request->path());
        return bridge<Asura, OpType::kRemoveFile>(Asura::kOpVersion, rsm, remove, &result).get();
    });
}

// The protobuf default implementation loses the application error code.
#define UNIMPLEMENTED_METHOD(name)                                                                                     \
    ASURA_SERVICE_METHOD(name) {                                                                                       \
        brpc::ClosureGuard done_guard(done);                                                                           \
        static_cast<brpc::Controller*>(controller)->SetFailed(PAIN_ERR_UNIMPLEMENTED, #name " is not implemented");    \
    }

UNIMPLEMENTED_METHOD(CloseFile)
UNIMPLEMENTED_METHOD(SealFile)
UNIMPLEMENTED_METHOD(NewChunk)
UNIMPLEMENTED_METHOD(CheckInChunk)
UNIMPLEMENTED_METHOD(SealChunk)
UNIMPLEMENTED_METHOD(SealAndNewChunk)

#undef UNIMPLEMENTED_METHOD

} // namespace pain::asura

#undef ASURA_SERVICE_METHOD
