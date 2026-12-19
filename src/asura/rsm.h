#pragma once

#include <bthread/mutex.h>
#include <condition_variable>
#include <map>
#include <thread>
#include "common/cluster/heartbeat.h"
#include "common/rsm/rsm.h"

namespace pain::asura {

// Open and recover groups off the heartbeat thread. Only running groups
// are reported to the RS, which retries any missing assignments.
class PartitionManager final : public common::ReplicaHost {
public:
    PartitionManager(std::string address, std::string data_path, int election_timeout_ms);
    ~PartitionManager() override;

    void assign(const proto::Partition& partition) override;
    void report(proto::yama::HeartbeatRequest* request) const override;
    Status lookup(uint32_t id, std::string_view path, common::RsmPtr* rsm) const;
    void stop() override;

private:
    struct Replica {
        proto::Partition partition;
        common::RsmPtr rsm;
    };

    void run(std::stop_token stop);
    Status start_replica(const proto::Partition& partition);

    std::string _address;
    std::string _data_path;
    int _election_timeout_ms;
    mutable bthread::Mutex _mutex;
    std::map<uint32_t, Replica> _replicas;
    std::map<uint32_t, proto::Partition> _pending;
    std::condition_variable_any _queued;
    std::jthread _worker;
};

} // namespace pain::asura
