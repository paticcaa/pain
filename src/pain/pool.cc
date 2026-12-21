#include <braft/route_table.h>
#include <fcntl.h>
#include <pain/base/object_id.h>
#include <pain/file_stream.h>
#include <pain/file_stream_impl.h>
#include <pain/pool.h>
#include <pain/proto/asura.pb.h>
#include <pain/proto/yama.pb.h>
#include <fmt/ranges.h>
#include "asura/sdk/rpc_client.h"
#include "common/cluster/range.h"

namespace pain {
namespace {
template <typename Method, typename Request, typename Response>
Status call(const proto::yama::Pool& routes, const char* path, Method method, Request* request, Response* response) {
    auto status = common::normalize_path(path ? path : "", request->mutable_path());
    if (!status.ok()) {
        return status;
    }
    const auto* part = common::locate_partition(routes, request->path());
    if (part == nullptr) {
        return Status(PAIN_ERR_INTERNAL, "No partition for path '%s' in pool '%s'", path, routes.name().c_str());
    }
    request->set_partition_id(part->id());
    return asura::call_rpc(part->group().c_str(), method, request, response);
}
} // namespace

Pool::Pool(proto::yama::Pool&& routes) : _routes(std::make_unique<proto::yama::Pool>(std::move(routes))) {}
Pool::~Pool() = default;

Status Pool::from_routes(proto::yama::Pool&& routes, Pool** pool) {
    if (!routes.ready() || routes.partitions().empty()) {
        return Status(PAIN_ERR_UNAVAILABLE, "Pool %s is not ready", routes.name().c_str());
    }
    for (const auto& part : routes.partitions()) {
        auto peers = fmt::format("{}", fmt::join(part.peers(), ","));
        if (braft::rtb::update_configuration(part.group(), peers) != 0 ||
            braft::rtb::update_leader(part.group(), braft::PeerId(part.leader())) != 0) {
            return Status(PAIN_ERR_INTERNAL, "Invalid route for partition %u", part.id());
        }
    }
    *pool = new Pool(std::move(routes));
    return Status::OK();
}

Status Pool::open(const char* path, int flags, FileStream** file_stream) {
    SPAN("pain", open_file_span);
    if (file_stream == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "File stream output is required");
    }
    proto::asura::OpenFileRequest request;
    proto::asura::OpenFileResponse response;
    uint32_t asura_flags = (flags & O_ACCMODE) == O_RDONLY ? proto::asura::OPEN_READ : proto::asura::OPEN_APPEND;
    if ((flags & O_CREAT) != 0) {
        asura_flags |= proto::asura::OPEN_CREATE;
    }
    request.set_flags(asura_flags);
    auto status = call(*_routes, path, &proto::asura::AsuraService::OpenFile, &request, &response);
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
    proto::asura::RemoveFileRequest request;
    proto::asura::RemoveFileResponse response;
    return call(*_routes, path, &proto::asura::AsuraService::RemoveFile, &request, &response);
}

Status Pool::mkdir(const char* path) {
    proto::asura::MkdirRequest request;
    proto::asura::MkdirResponse response;
    return call(*_routes, path, &proto::asura::AsuraService::Mkdir, &request, &response);
}

} // namespace pain
