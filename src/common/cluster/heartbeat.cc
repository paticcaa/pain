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

DEFINE_string(pain_common_cluster_yama_address, "", "Yama endpoint or brpc naming URI");
DEFINE_int32(pain_common_cluster_heartbeat_interval_ms, 1000, "Interval between Yama heartbeats");

namespace pain::common {

Status Heartbeat::configure(proto::yama::Role role, const std::string& endpoint, ReplicaHost* replicas) {
    if (FLAGS_pain_common_cluster_heartbeat_interval_ms <= 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Heartbeat interval must be positive");
    }
    _node.set_role(role);
    _node.set_endpoint(endpoint);
    _replicas = replicas;
    auto status = yama::connect(
        &_channel, FLAGS_pain_common_cluster_yama_address, FLAGS_pain_common_cluster_heartbeat_interval_ms);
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
    const auto registered = std::ranges::find_if(cluster.nodes(), [this](const auto& member) {
        return member.node().role() == _node.role() && member.node().endpoint() == _node.endpoint();
    });
    if (registered == cluster.nodes().end()) {
        return Status(PAIN_ERR_PERMISSION_DENIED, "Register this role and listen address with Yama before startup");
    }
    if (cluster.cluster_id() == 0 || registered->node().id() == 0 || cluster.session_id().empty()) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Missing cluster identity or session");
    }
    if (_cluster_id != 0 && (_cluster_id != cluster.cluster_id() || _node.id() != registered->node().id())) {
        return Status(PAIN_ERR_STALE, "Yama changed cluster or member identity");
    }
    _cluster_id = cluster.cluster_id();
    _node.set_id(registered->node().id());
    _session_id = cluster.session_id();
    return Status::OK();
}

Status Heartbeat::send() {
    if (_session_id.empty()) {
        auto status = lookup_membership();
        if (!status.ok()) {
            return status;
        }
    }
    proto::yama::HeartbeatRequest request;
    request.set_cluster_id(_cluster_id);
    request.set_session_id(_session_id);
    *request.mutable_node() = _node;
    if (_replicas != nullptr) {
        _replicas->report(&request);
    }
    if (_disks != nullptr) {
        _disks->report(request.mutable_disks());
    }
    proto::yama::HeartbeatResponse response;
    brpc::Controller controller;
    auto status = yama::call_rpc(_channel, controller, &proto::yama::YamaService::Heartbeat, request, &response);
    if (_disks != nullptr && status.error_code() == PAIN_ERR_NOT_FOUND) {
        // A rejected disk report does not remove the Oni instance. Keep reporting
        // the same local inventory until the registration is complete.
        PLOG_WARN(("desc", "Yama rejected disk report")("error", status.error_str()));
        _joined = true;
        return Status::OK();
    }
    if (!status.ok()) {
        if (status.error_code() == PAIN_ERR_STALE) {
            // A new Yama session must rediscover this node before accepting its
            // report. The same cluster keeps the running Raft groups.
            _joined = false;
            _session_id.clear();
            auto membership = lookup_membership();
            if (!membership.ok() && _replicas != nullptr) {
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
                    PLOG_WARN(("desc", "Yama heartbeat failed")("error", status.error_str()));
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
    // may still be fresh at Yama, so only this process can signal its join.
    controller->http_response().set_content_type("text/plain");
    if (!_joined) {
        controller->http_response().set_status_code(brpc::HTTP_STATUS_SERVICE_UNAVAILABLE);
        controller->response_attachment().append("Waiting for Yama");
        return;
    }
    controller->response_attachment().append("OK");
}

} // namespace pain::common
