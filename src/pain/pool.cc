#include <braft/route_table.h>
#include <fcntl.h>
#include <pain/base/object_id.h>
#include <pain/file_stream.h>
#include <pain/file_stream_impl.h>
#include <pain/pool.h>
#include <pain/proto/asura.pb.h>
#include <pain/proto/deva.pb.h>
#include <fmt/ranges.h>
#include "common/cluster/range.h"
#include "deva/sdk/rpc_client.h"

namespace pain {
namespace {
template <typename Method, typename Request, typename Response>
Status call(const proto::asura::Pool& routes, const char* path, Method method, Request* request, Response* response) {
    auto status = common::normalize_path(path ? path : "", request->mutable_path());
    if (!status.ok()) {
        return status;
    }
    const auto* part = common::locate_partition(routes, request->path());
    if (part == nullptr) {
        return Status(ENOENT, "No partition for path");
    }
    request->set_partition_id(part->id());
    return deva::call_rpc(part->group().c_str(), method, request, response);
}
} // namespace

Pool::Pool(proto::asura::Pool&& routes) : _routes(std::make_unique<proto::asura::Pool>(std::move(routes))) {}
Pool::~Pool() = default;

Status Pool::from_routes(proto::asura::Pool&& routes, Pool** pool) {
    if (!routes.ready() || routes.partitions().empty()) {
        return Status(EAGAIN, "Pool %s is not ready", routes.name().c_str());
    }
    for (const auto& part : routes.partitions()) {
        auto peers = fmt::format("{}", fmt::join(part.peers(), ","));
        if (braft::rtb::update_configuration(part.group(), peers) != 0 ||
            braft::rtb::update_leader(part.group(), braft::PeerId(part.leader())) != 0) {
            return Status(EINVAL, "Invalid route for partition %u", part.id());
        }
    }
    *pool = new Pool(std::move(routes));
    return Status::OK();
}

Status Pool::open(const char* path, int flags, FileStream** file_stream) {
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
    auto status = call(*_routes, path, &proto::deva::DevaService::OpenFile, &request, &response);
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

Status Pool::remove(const char* path) {
    proto::deva::RemoveFileRequest request;
    proto::deva::RemoveFileResponse response;
    return call(*_routes, path, &proto::deva::DevaService::RemoveFile, &request, &response);
}

Status Pool::mkdir(const char* path) {
    proto::deva::MkdirRequest request;
    proto::deva::MkdirResponse response;
    return call(*_routes, path, &proto::deva::DevaService::Mkdir, &request, &response);
}

} // namespace pain
