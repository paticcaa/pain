#include <braft/route_table.h>
#include <pain/base/file_id.h>
#include <pain/file_stream.h>
#include <pain/file_stream_impl.h>
#include <pain/pool.h>
#include <pain/proto/asura.pb.h>
#include <pain/proto/yama.pb.h>
#include <fmt/ranges.h>
#include "asura/sdk/rpc_client.h"
#include "common/cluster/range.h"
#include "common/object_id_util.h"
#include "common/open_options.h"

namespace pain {
namespace {
void encode_options(const OpenOptions& options, proto::asura::OpenOptions* out) {
    out->set_mode(static_cast<proto::asura::OpenMode>(options.mode));
    if (options.redundancy) {
        if (const auto* copies = std::get_if<Replication>(&*options.redundancy)) {
            out->set_replicas(copies->replicas);
        } else {
            const auto& ec = std::get<ErasureCoding>(*options.redundancy);
            auto* coding = out->mutable_erasure_coding();
            coding->set_k(ec.k);
            coding->set_m(ec.m);
        }
    }
    if (options.failure_domain) {
        out->set_failure_domain(static_cast<proto::asura::FailureDomain>(*options.failure_domain));
    }
}

template <typename Method, typename Request, typename Response>
Status call(const proto::yama::Pool& routes, const char* path, Method method, Request* request, Response* response) {
    auto status = common::normalize_path(path ? path : "", request->mutable_path());
    if (!status.ok()) {
        return status;
    }
    const auto* part = common::locate_partition(routes.partitions(), request->path());
    if (part == nullptr) {
        return Status(PAIN_ERR_INTERNAL, "No partition for path '%s' in pool '%s'", path, routes.name().c_str());
    }
    request->set_cluster_id(routes.cluster_id());
    request->set_pool_id(routes.id());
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
        const auto key = common::partition_key(part);
        if (!key.valid() || key.cluster_id != routes.cluster_id() || key.pool_id != routes.id() ||
            key.group() != part.group()) {
            return Status(PAIN_ERR_INTERNAL, "Invalid pool partition identity");
        }
        auto peers = fmt::format("{}", fmt::join(part.peers(), ","));
        if (braft::rtb::update_configuration(part.group(), peers) != 0 ||
            braft::rtb::update_leader(part.group(), braft::PeerId(part.leader())) != 0) {
            return Status(PAIN_ERR_INTERNAL, "Invalid route for partition %u", part.id());
        }
    }
    *pool = new Pool(std::move(routes));
    return Status::OK();
}

Status Pool::open(const char* path, const OpenOptions& options, FileStream** file_stream) {
    SPAN("pain", open_file_span);
    if (file_stream == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "File stream output is required");
    }
    proto::asura::OpenFileRequest request;
    proto::asura::OpenFileResponse response;
    encode_options(options, request.mutable_options());
    auto status = common::validate_open_options(request.options());
    if (!status.ok()) {
        return status;
    }
    status = call(*_routes, path, &proto::asura::AsuraService::OpenFile, &request, &response);
    if (!status.ok()) {
        return status;
    }

    PLOG_DEBUG(("desc", "open file")("file_info", response.file_info().DebugString()));

    FileID file_id;
    status = common::from_proto(response.file_info().file_id(), &file_id);
    if (!status.ok()) {
        return status;
    }
    if (file_id.cluster_id() != _routes->cluster_id() || file_id.pool_id() != _routes->id()) {
        return Status(PAIN_ERR_STALE, "File belongs to a different cluster or pool");
    }
    auto file_stream_impl = new FileStreamImpl();
    file_stream_impl->_file_info.Swap(response.mutable_file_info());

    auto fs = new FileStream();
    fs->_impl = file_stream_impl;
    fs->_file_id = file_id;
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
