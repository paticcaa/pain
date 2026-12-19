#pragma once

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <pain/status.h>
#include "pain/proto/asura.pb.h"

namespace pain::common {

// An address or a brpc naming URI (file://, consul://, list://, ...).
Status connect_asura(brpc::Channel* channel, const std::string& address, int timeout_ms);

template <typename Request, typename Response>
using AsuraMethod = void (proto::asura::AsuraService::*)(google::protobuf::RpcController*,
                                                         const Request*,
                                                         Response*,
                                                         google::protobuf::Closure*);

template <typename Request, typename Response>
Status call_asura(brpc::Channel& channel,
                  brpc::Controller& controller,
                  AsuraMethod<Request, Response> method,
                  const Request& request,
                  Response* response) {
    proto::asura::AsuraService::Stub stub(&channel);
    (stub.*method)(&controller, &request, response, nullptr);
    if (controller.Failed()) {
        return Status(controller.ErrorCode(), controller.ErrorText());
    }
    const auto& header = response->header();
    return Status(header.status(), header.message());
}

} // namespace pain::common
