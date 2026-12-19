#include "asura/asura_service_impl.h"
#include <brpc/closure_guard.h>
#include <brpc/controller.h>

namespace pain::asura {
namespace {
void set_status(proto::Header* header, const Status& status) {
    header->set_status(status.error_code());
    header->set_message(status.error_str());
}
} // namespace

#define ASURA_METHOD(name)                                                                                             \
    void AsuraServiceImpl::name(::google::protobuf::RpcController* controller,                                         \
                                [[maybe_unused]] const proto::asura::name##Request* request,                           \
                                proto::asura::name##Response* response,                                                \
                                ::google::protobuf::Closure* done)

ASURA_METHOD(RegisterNode) {
    brpc::ClosureGuard guard(done);
    ASURA_SPAN(span, controller);
    auto status = _topology.register_node(request->identity());
    set_status(response->mutable_header(), status);
    if (status.ok()) {
        *response->mutable_node() = request->identity().node();
    }
}

ASURA_METHOD(Heartbeat) {
    brpc::ClosureGuard guard(done);
    ASURA_SPAN(span, controller);
    set_status(response->mutable_header(), _topology.heartbeat(*request, response));
}

ASURA_METHOD(InitializeCluster) {
    brpc::ClosureGuard guard(done);
    ASURA_SPAN(span, controller);
    set_status(response->mutable_header(), _topology.initialize(request->cluster_id()));
    response->set_cluster_id(request->cluster_id());
}

ASURA_METHOD(GetCluster) {
    brpc::ClosureGuard guard(done);
    ASURA_SPAN(span, controller);
    _topology.describe(response);
    set_status(response->mutable_header(), Status::OK());
}

ASURA_METHOD(CreatePool) {
    brpc::ClosureGuard guard(done);
    ASURA_SPAN(span, controller);
    set_status(response->mutable_header(), _topology.create_pool(*request, response->mutable_pool()));
}

ASURA_METHOD(GetPool) {
    brpc::ClosureGuard guard(done);
    ASURA_SPAN(span, controller);
    set_status(response->mutable_header(), _topology.get_pool(request->name(), response->mutable_pool()));
}

#undef ASURA_METHOD
} // namespace pain::asura
