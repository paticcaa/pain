#pragma once

#include <brpc/channel.h>
#include <brpc/health_reporter.h>
#include <pain/status.h>
#include <atomic>
#include "pain/proto/yama.pb.h"

namespace pain::common {

class ReplicaHost {
public:
    virtual ~ReplicaHost() = default;
    virtual void report(proto::yama::HeartbeatRequest* request) const = 0;
    virtual void assign(const proto::Partition& partition) = 0;
    virtual void stop() = 0;
};

class Heartbeat final : public brpc::HealthReporter {
public:
    Status configure(proto::yama::Role role, const std::string& endpoint, ReplicaHost* replicas = nullptr);
    Status run(brpc::Server& server, int idle_timeout_s);
    void GenerateReport(brpc::Controller* controller, google::protobuf::Closure* done) override;

private:
    Status lookup_membership();
    Status send();

    brpc::Channel _channel;
    proto::yama::Node _node;
    std::string _cluster_id;
    ReplicaHost* _replicas = nullptr;
    std::atomic<bool> _joined{false};
};

} // namespace pain::common
