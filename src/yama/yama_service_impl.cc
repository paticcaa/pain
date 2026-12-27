#include "yama/yama_service_impl.h"

#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include "common/rpc_status.h"

namespace pain::yama {
namespace {

void dispatch(const YamaServiceImpl::Leader& leader, brpc::Controller* controller, auto operation) {
    auto topology = leader();
    if (!topology) {
        controller->SetFailed(PAIN_ERR_NOT_LEADER, "Not the Yama leader");
        return;
    }
    auto status = operation(*topology);
    // The operation may already have committed. Do not redirect across a term change.
    if (topology != leader()) {
        controller->SetFailed(PAIN_ERR_UNAVAILABLE, "Yama leader changed during the request");
        return;
    }
    common::set_rpc_status(controller, status);
}

} // namespace

void YamaServiceImpl::GenerateReport(brpc::Controller* controller, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    controller->http_response().set_content_type("text/plain");
    const auto* replica = controller->http_request().uri().GetQuery("replica");
    const bool check_replica = replica != nullptr && *replica == "1";
    if (!check_replica && !_leader()) {
        controller->http_response().set_status_code(brpc::HTTP_STATUS_SERVICE_UNAVAILABLE);
        controller->response_attachment().append("Not the Yama leader");
        return;
    }
    controller->response_attachment().append("OK");
}

#define YAMA_METHOD(name)                                                                                              \
    void YamaServiceImpl::name(::google::protobuf::RpcController* controller,                                          \
                               [[maybe_unused]] const proto::yama::name##Request* request,                             \
                               [[maybe_unused]] proto::yama::name##Response* response,                                 \
                               ::google::protobuf::Closure* done)

YAMA_METHOD(RegisterNode) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    dispatch(_leader, cntl, [&](Topology& topology) {
        return topology.register_node(request->node(), response->mutable_node());
    });
}

YAMA_METHOD(AddDisk) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    dispatch(_leader, cntl, [&](Topology& topology) {
        return topology.add_disk(*request, response->mutable_node());
    });
}

YAMA_METHOD(Heartbeat) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    dispatch(_leader, cntl, [&](Topology& topology) {
        return topology.heartbeat(*request, response);
    });
}

YAMA_METHOD(InitializeCluster) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    dispatch(_leader, cntl, [](Topology& topology) {
        return topology.initialize();
    });
}

YAMA_METHOD(GetCluster) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    dispatch(_leader, cntl, [&](Topology& topology) {
        topology.describe(response);
        return Status::OK();
    });
}

YAMA_METHOD(CreatePool) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    dispatch(_leader, cntl, [&](Topology& topology) {
        return topology.create_pool(*request, response->mutable_pool());
    });
}

YAMA_METHOD(GetPool) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    dispatch(_leader, cntl, [&](Topology& topology) {
        return topology.get_pool(request->name(), response->mutable_pool());
    });
}

#undef YAMA_METHOD
} // namespace pain::yama
