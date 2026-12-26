#pragma once

#include <bthread/condition_variable.h>
#include <bthread/mutex.h>
#include <pain/status.h>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <vector>
#include "common/cluster/range.h"
#include "common/disk.h"
#include "yama/events.h"

namespace rocksdb {
class DB;
}

namespace pain::yama {

class Topology {
public:
    using Clock = std::chrono::steady_clock;
    using Now = std::function<Clock::time_point()>;
    explicit Topology(std::chrono::milliseconds timeout, MemberEventSink emit = {}, Now now = Clock::now);
    ~Topology();

    Status open(const std::string& directory, uint32_t cluster_id, bool create_if_missing = false);
    Status register_node(const proto::yama::Node& node, proto::yama::Node* result = nullptr);
    Status add_disk(const proto::yama::AddDiskRequest& request, proto::yama::Node* result);
    Status heartbeat(const proto::yama::HeartbeatRequest& request, proto::yama::HeartbeatResponse* response);
    void check_heartbeats();
    Status initialize();
    void describe(proto::yama::GetClusterResponse* response);
    Status create_pool(const proto::yama::CreatePoolRequest& request, proto::yama::Pool* result);
    Status get_pool(const std::string& name, proto::yama::Pool* result);

private:
    struct Observation {
        Clock::time_point expiration = Clock::time_point::min();
        int64_t last_heartbeat_ms = 0;
        bool timed_out = false;
        std::map<common::PartitionKey, bool> replicas;
        common::DiskList disks;
    };
    struct Member {
        bool online(Clock::time_point now) const {
            return last.expiration > now;
        }
        void expire(Clock::time_point now, std::vector<MemberEvent>& events);

        proto::yama::Node node;
        std::map<common::PartitionKey, const proto::Partition*> assignments;
        Observation last;
    };

    void publish(std::unique_lock<bthread::Mutex>& lock, const std::vector<MemberEvent>& events);
    Status add_disks_locked(uint32_t oni_id, const common::DiskList& disks, proto::yama::Node* result);
    Status commit(proto::yama::Catalog next);
    void install(proto::yama::Catalog next);
    void describe_pool(const proto::yama::Pool& plan, Clock::time_point now, proto::yama::Pool* result) const;

    const std::string _session_id;
    const std::chrono::milliseconds _timeout;
    MemberEventSink _emit;
    Now _now;
    bthread::Mutex _mutex;
    bthread::ConditionVariable _published;
    uint64_t _issued_batches = 0;
    uint64_t _published_batches = 0;
    std::unique_ptr<rocksdb::DB> _db;
    proto::yama::Catalog _catalog;
    // Derived indexes point into _catalog. Liveness is never persisted.
    std::map<std::string, const proto::yama::Pool*> _pools;
    std::map<std::string, Member> _members;
};

} // namespace pain::yama
