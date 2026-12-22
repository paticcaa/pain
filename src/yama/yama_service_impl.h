#pragma once

#include "yama/macro.h"
#include "yama/topology.h"

namespace pain::yama {

class YamaServiceImpl : public proto::yama::YamaService {
public:
    explicit YamaServiceImpl(Topology& topology) : _topology(topology) {}
    YAMA_RPC_ENTRY(RegisterNode);
    YAMA_RPC_ENTRY(AddDisk);
    YAMA_RPC_ENTRY(Heartbeat);
    YAMA_RPC_ENTRY(InitializeCluster);
    YAMA_RPC_ENTRY(GetCluster);
    YAMA_RPC_ENTRY(CreatePool);
    YAMA_RPC_ENTRY(GetPool);

private:
    Topology& _topology;
};

} // namespace pain::yama
