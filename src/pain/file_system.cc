#include <braft/route_table.h>
#include <brpc/channel.h>
#include <pain/base/object_id.h>
#include <pain/file_stream.h>
#include <pain/file_stream_impl.h>
#include <pain/file_system.h>
#include <pain/proto/asura.pb.h>
#include <pain/proto/deva.pb.h>
#include <fmt/ranges.h>
#include "common/cluster/range.h"
#include "common/cluster/rpc.h"
#include "deva/sdk/rpc_client.h"

namespace pain {

class FileSystemImpl {
public:
    Status load(const char* uri, const char* name) {
        brpc::Channel channel;
        auto status = cluster::connect(&channel, uri, deva::DEFAULT_TIMEOUT_MS);
        if (!status.ok()) {
            return status;
        }
        proto::asura::GetPoolRequest request;
        proto::asura::GetPoolResponse response;
        brpc::Controller controller;
        request.set_name(name);
        status = cluster::call(channel, controller, &proto::asura::AsuraService::GetPool, request, &response);
        if (!status.ok()) {
            return status;
        }
        _pool.Swap(response.mutable_pool());
        if (!_pool.ready() || _pool.partitions().empty()) {
            return Status(EAGAIN, "Pool %s is not ready", name);
        }
        for (const auto& part : _pool.partitions()) {
            auto peers = fmt::format("{}", fmt::join(part.peers(), ","));
            if (braft::rtb::update_configuration(part.group(), peers) != 0 ||
                braft::rtb::update_leader(part.group(), braft::PeerId(part.leader())) != 0) {
                return Status(EINVAL, "Invalid route for partition %u", part.id());
            }
        }
        return Status::OK();
    }

    template <typename Method, typename Request, typename Response>
    Status call(const char* path, Method method, Request* request, Response* response) const {
        auto status = cluster::normalize(path ? path : "", request->mutable_path());
        if (!status.ok()) {
            return status;
        }
        const auto* part = cluster::locate(_pool, request->path());
        if (part == nullptr) {
            return Status(ENOENT, "No partition for path");
        }
        request->set_partition_id(part->id());
        return deva::call_rpc(part->group().c_str(), method, request, response);
    }

private:
    proto::asura::Pool _pool;
};

FileSystem::FileSystem(std::unique_ptr<FileSystemImpl> impl) : _impl(std::move(impl)) {}
FileSystem::~FileSystem() = default;

Status FileSystem::create(const char* uri, FileSystem** fs) {
    return create(uri, "default", fs);
}

Status FileSystem::create(const char* uri, const char* pool, FileSystem** fs) {
    if (uri == nullptr || pool == nullptr || pool[0] == '\0' || fs == nullptr) {
        return Status(EINVAL, "RootServer address, pool and output are required");
    }
    auto impl = std::make_unique<FileSystemImpl>();
    auto status = impl->load(uri, pool);
    if (status.ok()) {
        *fs = new FileSystem(std::move(impl));
    }
    return status;
}

Status FileSystem::open(const char* path, int flags, FileStream** file_stream) {
    SPAN("pain", open_file_span);
    if (file_stream == nullptr) {
        return Status(EINVAL, "File stream output is required");
    }
    proto::deva::OpenFileRequest request;
    proto::deva::OpenFileResponse response;
    uint32_t deva_flags = (flags & O_ACCMODE) == O_RDONLY ? proto::deva::OPEN_READ : proto::deva::OPEN_APPEND;
    if ((flags & O_CREAT) != 0) {
        deva_flags |= proto::deva::OPEN_CREATE;
    }
    request.set_flags(deva_flags);
    auto status = _impl->call(path, &proto::deva::DevaService::OpenFile, &request, &response);
    if (!status.ok()) {
        return status;
    }

    PLOG_DEBUG(("desc", "open file")("file_info", response.file_info().DebugString()));

    auto file_info = response.file_info();
    auto file_stream_impl = new FileStreamImpl();
    file_stream_impl->_file_info = file_info;
    UUID uuid(file_info.file_id().uuid().high(), file_info.file_id().uuid().low());
    ObjectId id(file_info.file_id().partition_id(), uuid);
    file_stream_impl->_file_id = id.str();

    auto fs = new FileStream();
    fs->_impl = file_stream_impl;
    *file_stream = fs;
    return Status::OK();
}

Status FileSystem::remove(const char* path) {
    proto::deva::RemoveFileRequest request;
    proto::deva::RemoveFileResponse response;
    return _impl->call(path, &proto::deva::DevaService::RemoveFile, &request, &response);
}

Status FileSystem::mkdir(const char* path) {
    proto::deva::MkdirRequest request;
    proto::deva::MkdirResponse response;
    return _impl->call(path, &proto::deva::DevaService::Mkdir, &request, &response);
}

} // namespace pain
