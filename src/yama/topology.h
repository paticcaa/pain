#pragma once

#include <bthread/condition_variable.h>
#include <bthread/mutex.h>
#include <pain/status.h>
#include <chrono>
#include <functional>
#include <map>
#include <mutex>
#include <vector>
#include "pain/proto/asura.pb.h"
#include "pain/proto/oni.pb.h"
#include "common/cluster/range.h"
#include "common/disk.h"
#include "yama/catalog_store.h"
#include "yama/events.h"

namespace pain::yama {

class Topology {
public:
    using Clock = std::chrono::steady_clock;
    using Now = std::function<Clock::time_point()>;
    using Commit = std::function<Status(const proto::yama::store::UpdateCatalogRequest&)>;

    Topology(Catalog catalog,
             Commit commit,
             std::chrono::milliseconds timeout,
             MemberEventSink emit = {},
             Now now = Clock::now);

    Status register_node(const proto::yama::Node& node, proto::yama::Node* result = nullptr);
    Status add_disk(const proto::yama::AddDiskRequest& request, proto::yama::Node* result);
    std::map<std::string, proto::yama::Role> targets();
    Status observe(const std::string& endpoint,
                   const proto::asura::HeartbeatResponse& report,
                   proto::asura::AssignReplicasRequest* missing);
    Status observe(const std::string& endpoint, const proto::oni::HeartbeatResponse& report);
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

    Member* find_member(const std::string& endpoint, proto::yama::Role role, uint32_t cluster_id, uint32_t id);
    void refresh(std::unique_lock<bthread::Mutex>& lock, Member& member, Observation current);
    void publish(std::unique_lock<bthread::Mutex>& lock, const std::vector<MemberEvent>& events);
    Status commit(const proto::yama::store::UpdateCatalogRequest& update);
    Status add_disks_locked(uint32_t oni_id, const common::DiskList& disks, proto::yama::Node* result);
    void install_pool(proto::yama::Pool pool);
    void describe_pool(const proto::yama::Pool& plan, Clock::time_point now, proto::yama::Pool* result) const;

    const std::chrono::milliseconds _timeout;
    MemberEventSink _emit;
    Now _now;
    bthread::Mutex _mutex;
    bthread::ConditionVariable _published;
    uint64_t _issued_batches = 0;
    uint64_t _published_batches = 0;
    // Only this session plans changes. The state machine writes to the store
    // independently, so waiting for commit never needs this mutex on apply.
    Commit _replicate;
    proto::yama::store::ClusterMeta _meta;
    std::map<std::string, proto::yama::Pool> _pools;
    std::map<std::string, Member> _members;
};

} // namespace pain::yama
