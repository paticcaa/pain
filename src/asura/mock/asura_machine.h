#pragma once

#include <brpc/server.h>
#include <pain/base/types.h>
#include <algorithm>
#include "asura/asura_service_impl.h"
#include "common/cluster/server.h"

namespace pain::asura::mock {

class AsuraMachine {
public:
    AsuraMachine(uint32_t id,
                 const std::string& data_path,
                 const std::string& group,
                 const std::string& address,
                 const std::vector<std::string>& peers) :
        _address(address),
        _partitions(1, id, common::parse_member_endpoint(address).value(), data_path, kElectionTimeoutMs) {
        _request.set_cluster_id(1);
        _request.set_asura_id(id);
        auto* partition = _request.add_assignments();
        partition->set_cluster_id(1);
        partition->set_pool_id(1);
        partition->set_id(1);
        partition->set_group(group);
        partition->mutable_peers()->Assign(peers.begin(), peers.end());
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

        return _partitions.assign(_request);
    }

    bool reports_leader(const braft::PeerId& peer) const {
        if (braft::PeerId(_address) != peer) {
            return false;
        }
        proto::asura::HeartbeatResponse heartbeat;
        _partitions.report(&heartbeat);
        return std::ranges::any_of(heartbeat.replicas(), [this](const auto& replica) {
            return replica.partition_id() == _request.assignments(0).id() && replica.leader();
        });
    }

    void stop() {
        _server.Stop(0);
        _server.Join();
        _partitions.stop();
    }

private:
    static constexpr int kElectionTimeoutMs = 1000;

    std::string _address;
    PartitionManager _partitions;
    proto::asura::AssignReplicasRequest _request;
    brpc::Server _server;
};

} // namespace pain::asura::mock
