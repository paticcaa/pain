#pragma once

#include <brpc/health_reporter.h>
#include <functional>
#include <memory>
#include "yama/macro.h"
#include "yama/topology.h"

namespace pain::yama {

class YamaServiceImpl : public proto::yama::YamaService, public brpc::HealthReporter {
public:
    using Leader = std::function<std::shared_ptr<Topology>()>;
    explicit YamaServiceImpl(Leader leader) : _leader(std::move(leader)) {}
    void GenerateReport(brpc::Controller* controller, google::protobuf::Closure* done) override;
    YAMA_RPC_ENTRY(RegisterNode);
    YAMA_RPC_ENTRY(AddDisk);
    YAMA_RPC_ENTRY(Heartbeat);
    YAMA_RPC_ENTRY(InitializeCluster);
    YAMA_RPC_ENTRY(GetCluster);
    YAMA_RPC_ENTRY(CreatePool);
    YAMA_RPC_ENTRY(GetPool);

private:
    Leader _leader;
};

} // namespace pain::yama
