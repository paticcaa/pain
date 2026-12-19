#include "common/cluster/heartbeat.h"
#include <brpc/closure_guard.h>
#include <pain/base/plog.h>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>
#include "common/cluster/identity.h"
#include "common/cluster/server.h"

DEFINE_string(common_cluster_rs_address, "", "RootServer endpoint or brpc naming URI");
DEFINE_string(common_cluster_identity_file, "identity.pb", "Provisioned node identity");
DEFINE_int32(common_cluster_heartbeat_interval_ms, 1000, "Interval between RootServer heartbeats");

namespace pain::cluster {

Status Heartbeat::configure(proto::asura::Role role, const std::string& endpoint, ReplicaHost* replicas) {
    if (FLAGS_common_cluster_heartbeat_interval_ms <= 0) {
        return Status(EINVAL, "Heartbeat interval must be positive");
    }
    auto status = load_identity(FLAGS_common_cluster_identity_file, &_identity);
    if (!status.ok()) {
        return status;
    }
    if (_identity.node().role() != role || _identity.node().endpoint() != endpoint) {
        return Status(EACCES, "Node identity does not match role or listen address");
    }
    _replicas = replicas;
    return connect(&_channel, FLAGS_common_cluster_rs_address, FLAGS_common_cluster_heartbeat_interval_ms);
}

Status Heartbeat::send() {
    proto::asura::HeartbeatRequest request;
    *request.mutable_identity() = _identity;
    if (_replicas != nullptr) {
        _replicas->report(&request);
    }
    proto::asura::HeartbeatResponse response;
    brpc::Controller controller;
    auto status = call(_channel, controller, &proto::asura::AsuraService::Heartbeat, request, &response);
    if (!status.ok()) {
        return status;
    }
    if (_replicas != nullptr) {
        for (const auto& partition : response.assignments()) {
            _replicas->assign(partition);
        }
    }
    return Status::OK();
}

Status Heartbeat::run(brpc::Server& server, int idle_timeout_s) {
    auto status = start_server(server, _identity.node().endpoint(), idle_timeout_s, this);
    if (!status.ok()) {
        return status;
    }
    status = send();
    if (!status.ok()) {
        server.Stop(0);
        server.Join();
        return status;
    }

    _joined = true;
    std::jthread worker([this](std::stop_token stop) {
        std::mutex mutex;
        std::unique_lock lock(mutex);
        std::condition_variable_any cv;
        while (!stop.stop_requested()) {
            cv.wait_for(lock, stop, std::chrono::milliseconds(FLAGS_common_cluster_heartbeat_interval_ms), [] {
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

} // namespace pain::cluster
