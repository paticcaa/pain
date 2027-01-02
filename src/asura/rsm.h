#pragma once

#include <bthread/mutex.h>
#include <pain/base/file_id.h>
#include <condition_variable>
#include <map>
#include <thread>
#include "common/cluster/heartbeat.h"
#include "common/cluster/range.h"
#include "common/rsm/rsm.h"

namespace pain::asura {

// Open and recover groups off the heartbeat thread. Only running groups
// are reported to Yama, which retries any missing assignments.
class PartitionManager final : public common::ReplicaHost {
public:
    PartitionManager(std::string address, std::string data_path, int election_timeout_ms);
    ~PartitionManager() override;

    void assign(const proto::Partition& partition) override;
    void report(proto::yama::HeartbeatRequest* request) const override;
    Status lookup(common::PartitionKey key, std::string_view path, common::RsmPtr* rsm) const;
    Status lookup(const FileID& file, common::RsmPtr* rsm) const;
    void stop() override;

private:
    struct Replica {
        proto::Partition partition;
        common::RsmPtr rsm;
    };

    Status find_leader_locked(common::PartitionKey key, const Replica** replica) const;
    void run(std::stop_token stop);
    Status start_replica(const proto::Partition& partition);

    std::string _address;
    std::string _data_path;
    int _election_timeout_ms;
    mutable bthread::Mutex _mutex;
    std::map<common::PartitionKey, Replica> _replicas;
    std::map<common::PartitionKey, proto::Partition> _pending;
    std::condition_variable_any _queued;
    std::jthread _worker;
};

} // namespace pain::asura
