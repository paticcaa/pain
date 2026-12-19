#pragma once

#include <bthread/mutex.h>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <vector>
#include "pain/proto/asura.pb.h"
#include "common/store.h"

namespace pain::asura {

// Administrative changes commit one consistent catalog before becoming visible.
// Heartbeats only update expiring observations; they never mutate the catalog.
class Topology {
public:
    using Clock = std::chrono::steady_clock;
    using Now = std::function<Clock::time_point()>;
    Topology(common::StorePtr store, std::chrono::milliseconds timeout, Now now = Clock::now);

    Status load();
    Status register_node(const proto::asura::Identity& identity);
    Status heartbeat(const proto::asura::HeartbeatRequest& request, proto::asura::HeartbeatResponse* response);
    Status initialize(const std::string& cluster_id);
    void describe(proto::asura::GetClusterResponse* response);
    Status create_pool(const proto::asura::CreatePoolRequest& request, proto::asura::Pool* result);
    Status get_pool(const std::string& name, proto::asura::Pool* result);

private:
    // Keep the catalog and its indexes alive together. A single replacement
    // publishes the durable plan to heartbeat, placement and routing lookups.
    struct State {
        struct Member {
            const proto::asura::Identity* identity;
            std::vector<const proto::Partition*> assignments;
        };
        explicit State(proto::asura::Catalog catalog) : data(std::move(catalog)) {}
        Status index();

        const proto::asura::Catalog data;
        std::map<std::string_view, Member> members;
        std::map<std::string_view, const proto::asura::Pool*> pools;
        uint32_t last_id = 0;
    };

    struct Observation {
        Clock::time_point expiration;
        int64_t last_heartbeat_ms = 0;
        std::map<uint32_t, bool> replicas;
    };
    enum class Change {
        kCommit,
        kRestore
    };
    Status publish(proto::asura::Catalog next, Change change = Change::kCommit);
    const Observation* online(const std::string& endpoint, Clock::time_point now) const;
    void describe_pool(const proto::asura::Pool& plan, Clock::time_point now, proto::asura::Pool* result) const;

    common::StorePtr _store;
    const std::chrono::milliseconds _timeout;
    Now _now;
    bthread::Mutex _mutex;
    std::unique_ptr<const State> _state;
    std::map<std::string, Observation> _observations;
};

} // namespace pain::asura
