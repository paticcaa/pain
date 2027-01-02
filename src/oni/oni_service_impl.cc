#include "oni/oni_service_impl.h"

#include <brpc/controller.h>

#include <pain/base/plog.h>
#include <pain/base/tracer.h>
#include "common/object_id_util.h"
#include "common/rpc_status.h"
#include "oni/bank.h"
#include "oni/chunk.h"
#include "oni/macro.h"

#define ONI_SERVICE_METHOD(name)                                                                                       \
    void OniServiceImpl::name(::google::protobuf::RpcController* controller,                                           \
                              [[maybe_unused]] const pain::proto::oni::name##Request* request,                         \
                              [[maybe_unused]] pain::proto::oni::name##Response* response,                             \
                              ::google::protobuf::Closure* done)

namespace pain::oni {
namespace {

template <class Action>
void with_chunk(Bank& bank, brpc::Controller* controller, const proto::ChunkID& encoded, Action action) {
    ChunkID id;
    auto status = common::from_proto(encoded, &id);
    if (status.ok()) {
        Tracer::GetCurrentSpan()->SetAttribute("chunk", id.to_string());
        ChunkPtr chunk;
        status = bank.get_chunk(id, &chunk);
        if (status.ok()) {
            status = action(*chunk);
        }
    }
    common::set_rpc_status(controller, status);
}

} // namespace

ONI_SERVICE_METHOD(Heartbeat) {
    brpc::ClosureGuard done_guard(done);
    DEFINE_SPAN(span, controller);
    _disks.report(response);
}

ONI_SERVICE_METHOD(AddDisk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);
    common::set_rpc_status(
        cntl, _disks.add(request->cluster_id(), request->oni_id(), request->disks(), response->mutable_disks()));
}

ONI_SERVICE_METHOD(CreateChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);

    ChunkID id;
    auto status = common::from_proto(request->chunk_id(), &id);
    if (status.ok()) {
        span->SetAttribute("chunk", id.to_string());
        const auto& options = request->chunk_options();
        if (!options.GetReflection()->GetUnknownFields(options).empty()) {
            status = Status(PAIN_ERR_UNIMPLEMENTED, "Unsupported chunk creation options");
        } else {
            ChunkPtr chunk;
            status = _bank.create_chunk({options.oni_id()}, id, &chunk);
        }
    }
    common::set_rpc_status(cntl, status);
}

ONI_SERVICE_METHOD(AppendChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);
    with_chunk(_bank, cntl, request->chunk_id(), [&](Chunk& chunk) {
        auto status = chunk.append(cntl->request_attachment(), request->offset());
        if (status.ok()) {
            response->set_offset(chunk.size());
        }
        return status;
    });
}

ONI_SERVICE_METHOD(ListChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);

    ChunkID start;
    if (request->has_start()) {
        auto status = common::from_proto(request->start(), &start);
        if (!status.ok()) {
            common::set_rpc_status(cntl, status);
            return;
        }
    }
    response->set_has_more(_bank.list_chunk(start, request->limit(), [&](const ChunkID& id) {
        common::to_proto(id, response->add_chunk_ids());
    }));
}

ONI_SERVICE_METHOD(ReadChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);
    with_chunk(_bank, cntl, request->chunk_id(), [&](Chunk& chunk) {
        auto status = chunk.read(request->offset(), request->length(), &cntl->response_attachment());
        if (status.ok()) {
            response->set_offset(request->offset());
            response->set_length(request->length());
        }
        return status;
    });
}

ONI_SERVICE_METHOD(QueryAndSealChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);
    with_chunk(_bank, cntl, request->chunk_id(), [&](Chunk& chunk) {
        uint64_t size = 0;
        auto status = chunk.query_and_seal(&size);
        if (status.ok()) {
            response->set_size(size);
        }
        return status;
    });
}

ONI_SERVICE_METHOD(RemoveChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);
    ChunkID id;
    auto status = common::from_proto(request->chunk_id(), &id);
    if (status.ok()) {
        span->SetAttribute("chunk", id.to_string());
        status = _bank.remove_chunk(id);
    }
    common::set_rpc_status(cntl, status);
}

ONI_SERVICE_METHOD(QueryChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);
    with_chunk(_bank, cntl, request->chunk_id(), [&](Chunk& chunk) {
        response->mutable_chunk_options()->set_oni_id(chunk.options().oni_id);
        response->set_size(chunk.size());
        response->set_sealed(chunk.state() == ChunkState::kSealed);
        return Status::OK();
    });
}

} // namespace pain::oni
