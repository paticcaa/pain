#pragma once

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <pain/status.h>
#include "pain/proto/yama.pb.h"

namespace pain::common {

// An address or a brpc naming URI (file://, consul://, list://, ...).
Status connect_yama(brpc::Channel* channel, const std::string& address, int timeout_ms);

template <typename Request, typename Response>
using YamaMethod = void (proto::yama::YamaService::*)(google::protobuf::RpcController*,
                                                      const Request*,
                                                      Response*,
                                                      google::protobuf::Closure*);

template <typename Request, typename Response>
Status call_yama(brpc::Channel& channel,
                 brpc::Controller& controller,
                 YamaMethod<Request, Response> method,
                 const Request& request,
                 Response* response) {
    proto::yama::YamaService::Stub stub(&channel);
    (stub.*method)(&controller, &request, response, nullptr);
    if (controller.Failed()) {
        return Status(controller.ErrorCode(), controller.ErrorText());
    }
    const auto& header = response->header();
    return Status(header.status(), header.message());
}

} // namespace pain::common
