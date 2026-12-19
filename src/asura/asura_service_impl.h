#pragma once

#include "asura/macro.h"
#include "asura/topology.h"

namespace pain::asura {

class AsuraServiceImpl : public proto::asura::AsuraService {
public:
    explicit AsuraServiceImpl(Topology& topology) : _topology(topology) {}
    ASURA_RPC_ENTRY(RegisterNode);
    ASURA_RPC_ENTRY(Heartbeat);
    ASURA_RPC_ENTRY(InitializeCluster);
    ASURA_RPC_ENTRY(GetCluster);
    ASURA_RPC_ENTRY(CreatePool);
    ASURA_RPC_ENTRY(GetPool);

private:
    Topology& _topology;
};

} // namespace pain::asura
