#pragma once

#include <brpc/channel.h>
#include <brpc/health_reporter.h>
#include <pain/status.h>
#include <atomic>
#include "pain/proto/yama.pb.h"
#include "common/disk.h"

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
    void set_disk_host(DiskHost& disks) {
        _disks = &disks;
    }
    Status run(brpc::Server& server, int idle_timeout_s);
    uint32_t cluster_id() const {
        return _cluster_id;
    }
    uint32_t node_id() const {
        return _node.id();
    }
    void GenerateReport(brpc::Controller* controller, google::protobuf::Closure* done) override;

private:
    Status lookup_membership();
    Status send();

    brpc::Channel _channel;
    proto::yama::Node _node;
    uint32_t _cluster_id = 0;
    std::string _session_id;
    ReplicaHost* _replicas = nullptr;
    DiskHost* _disks = nullptr;
    std::atomic<bool> _joined{false};
};

} // namespace pain::common
