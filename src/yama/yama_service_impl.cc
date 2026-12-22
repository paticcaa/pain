#include "yama/yama_service_impl.h"
#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include "common/rpc_status.h"

namespace pain::yama {

#define YAMA_METHOD(name)                                                                                              \
    void YamaServiceImpl::name(::google::protobuf::RpcController* controller,                                          \
                               [[maybe_unused]] const proto::yama::name##Request* request,                             \
                               [[maybe_unused]] proto::yama::name##Response* response,                                 \
                               ::google::protobuf::Closure* done)

YAMA_METHOD(RegisterNode) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    common::set_rpc_status(cntl, _topology.register_node(request->node(), response->mutable_node()));
}

YAMA_METHOD(AddDisk) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    common::set_rpc_status(cntl, _topology.add_disk(*request, response->mutable_node()));
}

YAMA_METHOD(Heartbeat) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    common::set_rpc_status(cntl, _topology.heartbeat(*request, response));
}

YAMA_METHOD(InitializeCluster) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    common::set_rpc_status(cntl, _topology.initialize());
}

YAMA_METHOD(GetCluster) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    _topology.describe(response);
}

YAMA_METHOD(CreatePool) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    common::set_rpc_status(cntl, _topology.create_pool(*request, response->mutable_pool()));
}

YAMA_METHOD(GetPool) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    common::set_rpc_status(cntl, _topology.get_pool(request->name(), response->mutable_pool()));
}

#undef YAMA_METHOD
} // namespace pain::yama
