#include "oni/oni_service_impl.h"

#include <brpc/controller.h>

#include <pain/base/plog.h>
#include <pain/base/tracer.h>
#include "butil/endpoint.h"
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

ChunkPtr find_chunk(brpc::Controller* controller, const ObjectId& id) {
    ChunkPtr chunk;
    common::set_rpc_status(controller, Bank::instance().get_chunk(id, &chunk));
    return chunk;
}

} // namespace

OniServiceImpl::OniServiceImpl() {}

ONI_SERVICE_METHOD(CreateChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);

    PLOG_DEBUG(("desc", __func__)                                                //
               ("remote_side", butil::endpoint2str(cntl->remote_side()).c_str()) //
               ("attached", cntl->request_attachment().size()));

    ChunkOptions options;

    ChunkPtr chunk;
    auto status = Bank::instance().create_chunk(options, request->partition_id(), &chunk);
    if (!status.ok()) {
        PLOG_ERROR(("desc", "failed to create chunk")("error", status.error_str()));
        common::set_rpc_status(cntl, status);
        return;
    }

    common::to_proto(chunk->chunk_id(), response->mutable_chunk_id());
}

ONI_SERVICE_METHOD(AppendChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);
    ObjectId chunk_id = common::from_proto(request->chunk_id());
    span->SetAttribute("chunk", chunk_id.str());
    PLOG_DEBUG(("desc", __func__)                                                //
               ("remote_side", butil::endpoint2str(cntl->remote_side()).c_str()) //
               ("chunk", chunk_id.str())                                         //
               ("offset", request->offset())                                     //
               ("attached", cntl->request_attachment().size()));

    auto chunk = find_chunk(cntl, chunk_id);
    if (!chunk) {
        return;
    }

    auto status = chunk->append(cntl->request_attachment(), request->offset());
    if (!status.ok()) {
        PLOG_ERROR(("desc", "failed to append chunk") //
                   ("chunk", chunk_id.str())          //
                   ("code", status.error_code())      //
                   ("error", status.error_str()));
        common::set_rpc_status(cntl, status);
        return;
    }

    // return new offset
    response->set_offset(chunk->size());
}

ONI_SERVICE_METHOD(ListChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);

    auto object_id = common::from_proto(request->start());

    PLOG_DEBUG(("desc", __func__)                                                //
               ("remote_side", butil::endpoint2str(cntl->remote_side()).c_str()) //
               ("start", object_id.str())                                        //
               ("limit", request->limit()));

    Bank::instance().list_chunk(object_id, request->limit(), [&](ObjectId object_id) {
        auto* u = response->add_chunk_ids();
        common::to_proto(object_id, u);
    });
}

ONI_SERVICE_METHOD(ReadChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);
    auto object_id = common::from_proto(request->chunk_id());
    span->SetAttribute("chunk", object_id.str());

    PLOG_DEBUG(("desc", __func__)                                                //
               ("remote_side", butil::endpoint2str(cntl->remote_side()).c_str()) //
               ("chunk", object_id.str())                                        //
               ("offset", request->offset())                                     //
               ("attached", cntl->request_attachment().size()));

    auto chunk = find_chunk(cntl, object_id);
    if (!chunk) {
        return;
    }

    auto status = chunk->read(request->offset(), request->length(), &cntl->response_attachment());
    if (!status.ok()) {
        PLOG_ERROR(("desc", "failed to read chunk")("chunk", object_id.str())("error", status.error_str()));
        common::set_rpc_status(cntl, status);
        return;
    }
}

ONI_SERVICE_METHOD(QueryAndSealChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);
    auto object_id = common::from_proto(request->chunk_id());
    span->SetAttribute("chunk", object_id.str());

    PLOG_DEBUG(("desc", __func__)                                                //
               ("remote_side", butil::endpoint2str(cntl->remote_side()).c_str()) //
               ("chunk", object_id.str()));

    auto chunk = find_chunk(cntl, object_id);
    if (!chunk) {
        return;
    }

    uint64_t size = 0;
    auto status = chunk->query_and_seal(&size);
    if (!status.ok()) {
        PLOG_ERROR(("desc", "failed to seal chunk")("chunk", object_id.str())("error", status.error_str()));
        common::set_rpc_status(cntl, status);
        return;
    }

    response->set_size(size);
}

ONI_SERVICE_METHOD(RemoveChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);
    auto object_id = common::from_proto(request->chunk_id());
    span->SetAttribute("chunk", object_id.str());

    PLOG_DEBUG(("desc", __func__)                                                //
               ("remote_side", butil::endpoint2str(cntl->remote_side()).c_str()) //
               ("chunk", object_id.str()));

    auto status = Bank::instance().remove_chunk(object_id);
    if (!status.ok()) {
        PLOG_ERROR(("desc", "failed to remove chunk")("chunk", object_id.str())("error", status.error_str()));
        common::set_rpc_status(cntl, status);
        return;
    }
}

ONI_SERVICE_METHOD(QueryChunk) {
    DEFINE_SPAN(span, controller);
    brpc::ClosureGuard done_guard(done);
    auto object_id = common::from_proto(request->chunk_id());
    span->SetAttribute("chunk", object_id.str());

    PLOG_DEBUG(("desc", __func__)                                                //
               ("remote_side", butil::endpoint2str(cntl->remote_side()).c_str()) //
               ("chunk", object_id.str()));

    auto chunk = find_chunk(cntl, object_id);
    if (!chunk) {
        return;
    }

    response->set_size(chunk->size());
    response->set_sealed(chunk->state() == ChunkState::kSealed);
}

} // namespace pain::oni
