#include "pain/file_stream_impl.h"
#include <brpc/closure_guard.h>
#include <pain/base/macro.h>
#include "pain/controller.h"

#define FILE_STREAM_METHOD(name)                                                                                       \
    void FileStreamImpl::name(::google::protobuf::RpcController* controller,                                           \
                              [[maybe_unused]] const ::pain::proto::name##Request* request,                            \
                              [[maybe_unused]] ::pain::proto::name##Response* response,                                \
                              ::google::protobuf::Closure* done) // NOLINT(readability-non-const-parameter)

namespace pain {

FILE_STREAM_METHOD(Append) {
    brpc::ClosureGuard done_guard(done);
    SPAN("pain", span);
    static_cast<Controller*>(controller)->set_status(Status(PAIN_ERR_UNIMPLEMENTED, "Append is not implemented"));
}

FILE_STREAM_METHOD(Read) {
    brpc::ClosureGuard done_guard(done);
    SPAN("pain", span);
    static_cast<Controller*>(controller)->set_status(Status(PAIN_ERR_UNIMPLEMENTED, "Read is not implemented"));
}

} // namespace pain
