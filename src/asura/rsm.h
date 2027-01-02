#pragma once

#include <bthread/mutex.h>
#include <pain/base/file_id.h>
#include <condition_variable>
#include <map>
#include <thread>
#include "pain/proto/asura.pb.h"
#include "common/cluster/range.h"
#include "common/rsm/rsm.h"

namespace pain::asura {

// Recover groups off the RPC thread. Only running groups appear in reports.
class PartitionManager {
public:
    PartitionManager(uint32_t cluster_id,
                     uint32_t asura_id,
                     const butil::EndPoint& address,
                     std::string data_path,
                     int election_timeout_ms);
    ~PartitionManager();

    Status assign(const proto::asura::AssignReplicasRequest& request);
    void report(proto::asura::HeartbeatResponse* response) const;
    Status lookup(common::PartitionKey key, std::string_view path, common::RsmPtr* rsm) const;
    Status lookup(const FileID& file, common::RsmPtr* rsm) const;
    void stop();

private:
    struct Assignment {
        proto::Partition partition;
        braft::Configuration peers;
    };

    struct Replica {
        proto::Partition partition;
        common::RsmPtr rsm;
    };

    Status find_leader_locked(common::PartitionKey key, const Replica** replica) const;
    void run(std::stop_token stop);
    Status start_replica(const Assignment& assignment);

    const uint32_t _cluster_id;
    const uint32_t _asura_id;
    const butil::EndPoint _address;
    std::string _data_path;
    int _election_timeout_ms;
    mutable bthread::Mutex _mutex;
    std::map<common::PartitionKey, Replica> _replicas;
    std::map<common::PartitionKey, Assignment> _pending;
    std::condition_variable_any _queued;
    std::jthread _worker;
};

} // namespace pain::asura
