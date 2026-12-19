#pragma once

#include <bthread/mutex.h>
#include <pain/status.h>
#include <chrono>
#include <functional>
#include <map>
#include "pain/proto/asura.pb.h"

namespace pain::asura {

// All membership, placement and liveness state belongs to this RS process.
class Topology {
public:
    using Clock = std::chrono::steady_clock;
    using Now = std::function<Clock::time_point()>;
    explicit Topology(std::chrono::milliseconds timeout, Now now = Clock::now);

    Status register_node(const proto::asura::Node& node);
    Status heartbeat(const proto::asura::HeartbeatRequest& request, proto::asura::HeartbeatResponse* response);
    Status initialize();
    void describe(proto::asura::GetClusterResponse* response);
    Status create_pool(const proto::asura::CreatePoolRequest& request, proto::asura::Pool* result);
    Status get_pool(const std::string& name, proto::asura::Pool* result);

private:
    struct Observation {
        Clock::time_point expiration = Clock::time_point::min();
        int64_t last_heartbeat_ms = 0;
        std::map<uint32_t, bool> replicas;
    };
    struct Member {
        explicit Member(proto::asura::Role role) : role(role) {}
        bool online(Clock::time_point now) const {
            return last.expiration > now;
        }

        proto::asura::Role role;
        // Points into immutable pool plans owned by _pools.
        std::map<uint32_t, const proto::Partition*> assignments;
        Observation last;
    };

    void describe_pool(const proto::asura::Pool& plan, Clock::time_point now, proto::asura::Pool* result) const;

    const std::string _cluster_id;
    const std::chrono::milliseconds _timeout;
    Now _now;
    bthread::Mutex _mutex;
    bool _initialized = false;
    uint32_t _last_partition_id = 0;
    std::map<std::string, proto::asura::Pool> _pools;
    std::map<std::string, Member> _members;
};

} // namespace pain::asura
