#include "common/cluster/heartbeat.h"
#include <brpc/closure_guard.h>
#include <pain/base/plog.h>
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>
#include "common/cluster/server.h"
#include "yama/sdk/rpc_client.h"

DEFINE_string(pain_common_cluster_rs_address, "", "RootServer endpoint or brpc naming URI");
DEFINE_int32(pain_common_cluster_heartbeat_interval_ms, 1000, "Interval between RootServer heartbeats");

namespace pain::common {

Status Heartbeat::configure(proto::yama::Role role, const std::string& endpoint, ReplicaHost* replicas) {
    if (FLAGS_pain_common_cluster_heartbeat_interval_ms <= 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Heartbeat interval must be positive");
    }
    _node.set_role(role);
    _node.set_endpoint(endpoint);
    _replicas = replicas;
    auto status =
        yama::connect(&_channel, FLAGS_pain_common_cluster_rs_address, FLAGS_pain_common_cluster_heartbeat_interval_ms);
    return status.ok() ? lookup_membership() : status;
}

Status Heartbeat::lookup_membership() {
    proto::yama::GetClusterResponse cluster;
    brpc::Controller controller;
    auto status = yama::call_rpc(
        _channel, controller, &proto::yama::YamaService::GetCluster, proto::yama::GetClusterRequest{}, &cluster);
    if (!status.ok()) {
        return status;
    }
    const bool registered = std::ranges::any_of(cluster.nodes(), [this](const auto& member) {
        return member.node().role() == _node.role() && member.node().endpoint() == _node.endpoint();
    });
    if (!registered) {
        return Status(PAIN_ERR_PERMISSION_DENIED,
                      "Register this role and listen address with RootServer before startup");
    }
    _cluster_id = cluster.cluster_id();
    return Status::OK();
}

Status Heartbeat::send() {
    if (_cluster_id.empty()) {
        auto status = lookup_membership();
        if (!status.ok()) {
            return status;
        }
    }
    proto::yama::HeartbeatRequest request;
    *request.mutable_node() = _node;
    request.set_cluster_id(_cluster_id);
    if (_replicas != nullptr) {
        _replicas->report(&request);
    }
    proto::yama::HeartbeatResponse response;
    brpc::Controller controller;
    auto status = yama::call_rpc(_channel, controller, &proto::yama::YamaService::Heartbeat, request, &response);
    if (!status.ok()) {
        // A fresh RS can reuse partition IDs. Stop old groups before rejoining.
        if (status.error_code() == PAIN_ERR_STALE) {
            _joined = false;
            _cluster_id.clear();
            if (_replicas != nullptr) {
                _replicas->stop();
            }
        }
        return status;
    }
    if (_replicas != nullptr) {
        for (const auto& partition : response.assignments()) {
            _replicas->assign(partition);
        }
    }
    _joined = true;
    return Status::OK();
}

Status Heartbeat::run(brpc::Server& server, int idle_timeout_s) {
    auto status = start_server(server, _node.endpoint(), idle_timeout_s, this);
    if (!status.ok()) {
        return status;
    }
    status = send();
    if (!status.ok()) {
        server.Stop(0);
        server.Join();
        return status;
    }

    std::jthread worker([this](std::stop_token stop) {
        std::mutex mutex;
        std::unique_lock lock(mutex);
        std::condition_variable_any cv;
        while (!stop.stop_requested()) {
            cv.wait_for(lock, stop, std::chrono::milliseconds(FLAGS_pain_common_cluster_heartbeat_interval_ms), [] {
                return false;
            });
            if (!stop.stop_requested()) {
                auto status = send();
                if (!status.ok()) {
                    PLOG_WARN(("desc", "RootServer heartbeat failed")("error", status.error_str()));
                }
            }
        }
    });
    // brpc stops and joins the server before returning. The scoped worker
    // stops before the caller releases the replica host or the RPC channel.
    server.RunUntilAskedToQuit();
    _joined = false;
    return Status::OK();
}

void Heartbeat::GenerateReport(brpc::Controller* controller, google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    // The listener opens before the first RPC. A previous process's heartbeat
    // may still be fresh at the RS, so only this process can signal its join.
    controller->http_response().set_content_type("text/plain");
    if (!_joined) {
        controller->http_response().set_status_code(brpc::HTTP_STATUS_SERVICE_UNAVAILABLE);
        controller->response_attachment().append("Waiting for RootServer");
        return;
    }
    controller->response_attachment().append("OK");
}

} // namespace pain::common
