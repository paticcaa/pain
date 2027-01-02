#pragma once

#include "pain/proto/asura.pb.h"
#include "asura/placement.h"
#include "asura/rsm.h"

#define ASURA_SERVICE_METHOD(name)                                                                                     \
    void name(::google::protobuf::RpcController* controller,                                                           \
              const pain::proto::asura::name##Request* request,                                                        \
              pain::proto::asura::name##Response* response,                                                            \
              ::google::protobuf::Closure* done) override

namespace pain::asura {

class AsuraServiceImpl : public pain::proto::asura::AsuraService {
public:
    explicit AsuraServiceImpl(PartitionManager& partitions, PlacementPolicy* placement = nullptr) :
        _partitions(partitions),
        _placement(placement) {}
    ~AsuraServiceImpl() override = default;
    ASURA_SERVICE_METHOD(Heartbeat);
    ASURA_SERVICE_METHOD(AssignReplicas);
    ASURA_SERVICE_METHOD(OpenFile);
    ASURA_SERVICE_METHOD(Mkdir);
    ASURA_SERVICE_METHOD(ReadDir);
    ASURA_SERVICE_METHOD(CloseFile);
    ASURA_SERVICE_METHOD(RemoveFile);
    ASURA_SERVICE_METHOD(SealFile);
    ASURA_SERVICE_METHOD(NewChunk);
    ASURA_SERVICE_METHOD(CheckInChunk);
    ASURA_SERVICE_METHOD(SealChunk);
    ASURA_SERVICE_METHOD(SealAndNewChunk);

private:
    PartitionManager& _partitions;
    PlacementPolicy* _placement;
};

} // namespace pain::asura

#undef ASURA_SERVICE_METHOD
