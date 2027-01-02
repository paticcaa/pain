#pragma once

#include <brpc/server.h>
#include <pain/base/types.h>
#include <algorithm>
#include "asura/asura_service_impl.h"
#include "common/cluster/server.h"

namespace pain::asura::mock {

class AsuraMachine {
public:
    AsuraMachine(const std::string& data_path,
                 const std::string& group,
                 const std::string& address,
                 const std::vector<std::string>& peers) :
        _address(address),
        _partitions(address, data_path, kElectionTimeoutMs) {
        _partition.set_cluster_id(1);
        _partition.set_pool_id(1);
        _partition.set_id(1);
        _partition.set_group(group);
        _partition.mutable_peers()->Assign(peers.begin(), peers.end());
    }

    Status start(PlacementPolicy* placement) {
        auto asura_service_impl = new pain::asura::AsuraServiceImpl(_partitions, placement);
        if (_server.AddService(asura_service_impl, brpc::SERVER_OWNS_SERVICE) != 0) {
            return Status(EINVAL, "Fail to add service");
        }

        if (braft::add_service(&_server, _address.c_str()) != 0) {
            return Status(EINVAL, "Fail to add raft service");
        }

        auto status = common::start_server(_server, _address, -1);
        if (!status.ok()) {
            return status;
        }

        _partitions.assign(_partition);
        return Status::OK();
    }

    bool reports_leader(const braft::PeerId& peer) const {
        if (braft::PeerId(_address) != peer) {
            return false;
        }
        proto::yama::HeartbeatRequest heartbeat;
        _partitions.report(&heartbeat);
        return std::ranges::any_of(heartbeat.replicas(), [this](const auto& replica) {
            return replica.partition_id() == _partition.id() && replica.leader();
        });
    }

    void stop() {
        _server.Stop(0);
        _partitions.stop();
        _server.Join();
    }

private:
    static constexpr int kElectionTimeoutMs = 1000;

    std::string _address;
    PartitionManager _partitions;
    proto::Partition _partition;
    brpc::Server _server;
};

} // namespace pain::asura::mock
