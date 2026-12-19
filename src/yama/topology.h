#pragma once

#include <bthread/mutex.h>
#include <pain/status.h>
#include <chrono>
#include <functional>
#include <map>
#include "pain/proto/yama.pb.h"

namespace pain::yama {

// All membership, placement and liveness state belongs to this RS process.
class Topology {
public:
    using Clock = std::chrono::steady_clock;
    using Now = std::function<Clock::time_point()>;
    explicit Topology(std::chrono::milliseconds timeout, Now now = Clock::now);

    Status register_node(const proto::yama::Node& node);
    Status heartbeat(const proto::yama::HeartbeatRequest& request, proto::yama::HeartbeatResponse* response);
    Status initialize();
    void describe(proto::yama::GetClusterResponse* response);
    Status create_pool(const proto::yama::CreatePoolRequest& request, proto::yama::Pool* result);
    Status get_pool(const std::string& name, proto::yama::Pool* result);

private:
    struct Observation {
        Clock::time_point expiration = Clock::time_point::min();
        int64_t last_heartbeat_ms = 0;
        std::map<uint32_t, bool> replicas;
    };
    struct Member {
        explicit Member(proto::yama::Role role) : role(role) {}
        bool online(Clock::time_point now) const {
            return last.expiration > now;
        }

        proto::yama::Role role;
        // Points into immutable pool plans owned by _pools.
        std::map<uint32_t, const proto::Partition*> assignments;
        Observation last;
    };

    void describe_pool(const proto::yama::Pool& plan, Clock::time_point now, proto::yama::Pool* result) const;

    const std::string _cluster_id;
    const std::chrono::milliseconds _timeout;
    Now _now;
    bthread::Mutex _mutex;
    bool _initialized = false;
    uint32_t _last_partition_id = 0;
    std::map<std::string, proto::yama::Pool> _pools;
    std::map<std::string, Member> _members;
};

} // namespace pain::yama
