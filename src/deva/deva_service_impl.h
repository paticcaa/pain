#pragma once

#include "pain/proto/deva.pb.h"
#include "deva/rsm.h"

#define DEVA_SERVICE_METHOD(name)                                                                                      \
    void name(::google::protobuf::RpcController* controller,                                                           \
              const pain::proto::deva::name##Request* request,                                                         \
              pain::proto::deva::name##Response* response,                                                             \
              ::google::protobuf::Closure* done) override

namespace pain::deva {

class DevaServiceImpl : public pain::proto::deva::DevaService {
public:
    explicit DevaServiceImpl(PartitionManager& partitions) : _partitions(partitions) {}
    ~DevaServiceImpl() override = default;
    DEVA_SERVICE_METHOD(OpenFile);
    DEVA_SERVICE_METHOD(Mkdir);
    DEVA_SERVICE_METHOD(ReadDir);

private:
    PartitionManager& _partitions;
};

} // namespace pain::deva

#undef DEVA_SERVICE_METHOD
