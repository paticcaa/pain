#include "yama/yama_service_impl.h"
#include <brpc/closure_guard.h>
#include <brpc/controller.h>

namespace pain::yama {
namespace {
void set_status(proto::Header* header, const Status& status) {
    header->set_status(status.error_code());
    header->set_message(status.error_str());
}
} // namespace

#define YAMA_METHOD(name)                                                                                              \
    void YamaServiceImpl::name(::google::protobuf::RpcController* controller,                                          \
                               [[maybe_unused]] const proto::yama::name##Request* request,                             \
                               proto::yama::name##Response* response,                                                  \
                               ::google::protobuf::Closure* done)

YAMA_METHOD(RegisterNode) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    auto status = _topology.register_node(request->node());
    set_status(response->mutable_header(), status);
    if (status.ok()) {
        *response->mutable_node() = request->node();
    }
}

YAMA_METHOD(Heartbeat) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    set_status(response->mutable_header(), _topology.heartbeat(*request, response));
}

YAMA_METHOD(InitializeCluster) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    set_status(response->mutable_header(), _topology.initialize());
}

YAMA_METHOD(GetCluster) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    _topology.describe(response);
    set_status(response->mutable_header(), Status::OK());
}

YAMA_METHOD(CreatePool) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    set_status(response->mutable_header(), _topology.create_pool(*request, response->mutable_pool()));
}

YAMA_METHOD(GetPool) {
    brpc::ClosureGuard guard(done);
    YAMA_SPAN(span, controller);
    set_status(response->mutable_header(), _topology.get_pool(request->name(), response->mutable_pool()));
}

#undef YAMA_METHOD
} // namespace pain::yama
