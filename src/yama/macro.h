#pragma once

#include <pain/base/macro.h>

#define YAMA_SPAN(...) DEFINE_SPAN("yama", __VA_ARGS__)

#define YAMA_RPC_ENTRY(name)                                                                                           \
    void name(::google::protobuf::RpcController* controller,                                                           \
              const pain::proto::yama::name##Request* request,                                                         \
              pain::proto::yama::name##Response* response,                                                             \
              ::google::protobuf::Closure* done) override;
