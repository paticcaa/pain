#pragma once

#include "pain/proto/oni.pb.h"
#include "oni/disks.h"

#define ONI_SERVICE_METHOD(name)                                                                                       \
    void name(::google::protobuf::RpcController* controller,                                                           \
              const pain::proto::oni::name##Request* request,                                                          \
              pain::proto::oni::name##Response* response,                                                              \
              ::google::protobuf::Closure* done) override

namespace pain::oni {
class Bank;

class OniServiceImpl : public pain::proto::oni::OniService {
public:
    OniServiceImpl(Bank& bank, MemoryDisks& disks) : _bank(bank), _disks(disks) {}
    ~OniServiceImpl() override = default;
    ONI_SERVICE_METHOD(Heartbeat);
    ONI_SERVICE_METHOD(AddDisk);
    ONI_SERVICE_METHOD(CreateChunk);
    ONI_SERVICE_METHOD(AppendChunk);
    ONI_SERVICE_METHOD(ListChunk);
    ONI_SERVICE_METHOD(ReadChunk);
    ONI_SERVICE_METHOD(QueryChunk);
    ONI_SERVICE_METHOD(QueryAndSealChunk);
    ONI_SERVICE_METHOD(RemoveChunk);

private:
    Bank& _bank;
    MemoryDisks& _disks;
};

} // namespace pain::oni

#undef ONI_SERVICE_METHOD
