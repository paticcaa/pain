#include "asura/asura_service_impl.h"
#include <brpc/closure_guard.h>

#include <pain/base/macro.h>
#include <pain/base/uuid.h>
#include <sys/stat.h>
#include "pain/proto/asura_store.pb.h"
#include "asura/asura.h"
#include "asura/bridge.h"
#include "common/object_id_util.h"

#define ASURA_SERVICE_METHOD(name)                                                                                     \
    void AsuraServiceImpl::name(::google::protobuf::RpcController* controller,                                         \
                                const pain::proto::asura::name##Request* request,                                      \
                                pain::proto::asura::name##Response* response,                                          \
                                ::google::protobuf::Closure* done)

namespace pain::asura {

namespace {
namespace store = proto::asura::store;

template <typename Request, typename Response, typename Operation>
void dispatch(PartitionManager& partitions, const Request& request, Response* response, Operation operation) {
    common::RsmPtr rsm;
    auto status = partitions.lookup(request.partition_id(), request.path(), &rsm);
    if (status.ok()) {
        status = operation(rsm);
    }
    auto* header = response->mutable_header();
    header->set_status(status.error_code());
    header->set_message(status.error_str());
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
    dispatch(_partitions, *request, response, [&](const common::RsmPtr& rsm) {
        if ((request->flags() & proto::asura::OPEN_CREATE) != 0) {
            store::CreateFileRequest create;
            store::CreateFileResponse result;
            init_entry(&create, request->path(), DEFFILEMODE);
            common::to_proto(ObjectId::generate(request->partition_id()), create.mutable_file_id());
            auto status = bridge<Asura, OpType::kCreateFile>(1, rsm, create, &result).get();
            if (status.ok()) {
                response->mutable_file_info()->Swap(result.mutable_file_info());
            }
            return status;
        }
        store::GetFileInfoRequest lookup;
        store::GetFileInfoResponse result;
        lookup.set_path(request->path());
        auto status = bridge<Asura, OpType::kGetFileInfo>(1, rsm, lookup, &result).get();
        if (status.ok()) {
            response->mutable_file_info()->Swap(result.mutable_file_info());
        }
        return status;
    });
}

ASURA_SERVICE_METHOD(Mkdir) {
    brpc::ClosureGuard done_guard(done);
    DEFINE_SPAN("asura", span, controller);
    dispatch(_partitions, *request, response, [&](const common::RsmPtr& rsm) {
        store::CreateDirRequest create;
        store::CreateDirResponse result;
        init_entry(&create, request->path(), ACCESSPERMS);
        common::to_proto(ObjectId::generate(request->partition_id()), create.mutable_dir_id());
        auto status = bridge<Asura, OpType::kCreateDir>(1, rsm, create, &result).get();
        if (status.ok()) {
            response->mutable_file_info()->Swap(result.mutable_file_info());
        }
        return status;
    });
}

ASURA_SERVICE_METHOD(ReadDir) {
    brpc::ClosureGuard done_guard(done);
    DEFINE_SPAN("asura", span, controller);
    dispatch(_partitions, *request, response, [&](const common::RsmPtr& rsm) {
        store::ReadDirRequest read;
        store::ReadDirResponse result;
        read.set_path(request->path());
        auto status = bridge<Asura, OpType::kReadDir>(1, rsm, read, &result).get();
        if (status.ok()) {
            response->mutable_entries()->Swap(result.mutable_entries());
        }
        return status;
    });
}

} // namespace pain::asura

#undef ASURA_SERVICE_METHOD
