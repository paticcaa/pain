#include "yama/heartbeat.h"
#include <brpc/channel.h>
#include <bthread/bthread.h>
#include <pain/base/macro.h>
#include <pain/base/plog.h>
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include "common/rpc_status.h"
#include "yama/topology.h"

namespace pain::yama {
namespace {
using Leader = YamaServiceImpl::Leader;

// Each endpoint owns one reusable channel and at most one in-flight probe.
// A slow member cannot delay the next round for other members.
class Probe {
public:
    Probe(const Leader& leader, const std::shared_ptr<Topology>& topology, std::string endpoint) :
        _leader(leader),
        _topology(topology),
        _endpoint(std::move(endpoint)) {}
    ~Probe() {
        if (_worker != 0) {
            bthread_join(_worker, nullptr);
        }
    }

    bool connect(const brpc::ChannelOptions& options) {
        return _channel.Init(_endpoint.c_str(), &options) == 0;
    }

    bool idle() const {
        return _worker == 0 || bthread_stopped(_worker) != 0;
    }

    void start(proto::yama::Role role) {
        if (!idle()) {
            return;
        }
        _role = role;
        if (bthread_start_background(&_worker, nullptr, run, this) != 0) {
            PLOG_ERROR(("desc", "Cannot start heartbeat")("endpoint", _endpoint));
        }
    }

private:
    static void* run(void* context) {
        auto& probe = *static_cast<Probe*>(context);
        auto status = probe.poll();
        if (!status.ok() && status.error_str() != probe._last_error) {
            PLOG_WARN(("desc", "Member probe failed")("endpoint", probe._endpoint)("error", status.error_str()));
        }
        probe._last_error = status.error_str();
        return nullptr;
    }

    Status poll() {
        // A lease can expire while a probe is queued or waiting for its reply.
        if (_leader() != _topology) {
            return Status::OK();
        }
        SPAN("yama", span, "Heartbeat");
        span->SetAttribute("endpoint", _endpoint);
        brpc::Controller controller;
        inject_tracer(&controller);
        if (_role == proto::yama::ROLE_ONI) {
            proto::oni::OniService::Stub stub(&_channel);
            proto::oni::HeartbeatRequest request;
            proto::oni::HeartbeatResponse response;
            stub.Heartbeat(&controller, &request, &response, nullptr);
            if (controller.Failed() || _leader() != _topology) {
                return common::rpc_status(controller);
            }
            return _topology->observe(_endpoint, response);
        }

        proto::asura::AsuraService::Stub stub(&_channel);
        proto::asura::HeartbeatRequest request;
        proto::asura::HeartbeatResponse response;
        stub.Heartbeat(&controller, &request, &response, nullptr);
        if (controller.Failed() || _leader() != _topology) {
            return common::rpc_status(controller);
        }
        proto::asura::AssignReplicasRequest missing;
        auto status = _topology->observe(_endpoint, response, &missing);
        if (!status.ok() || missing.assignments().empty() || _leader() != _topology) {
            return status;
        }
        // Only a later heartbeat can confirm the replicas actually started.
        brpc::Controller assignment;
        inject_tracer(&assignment);
        proto::asura::AssignReplicasResponse accepted;
        stub.AssignReplicas(&assignment, &missing, &accepted, nullptr);
        return common::rpc_status(assignment);
    }

    const Leader& _leader;
    const std::shared_ptr<Topology> _topology;
    const std::string _endpoint;
    brpc::Channel _channel;
    bthread_t _worker = 0;
    proto::yama::Role _role = proto::yama::ROLE_UNKNOWN;
    std::string _last_error;
};
} // namespace

std::jthread start_heartbeats(Leader leader, std::chrono::milliseconds interval) {
    return std::jthread([leader = std::move(leader), interval](std::stop_token stop) {
        constexpr std::chrono::milliseconds kMaxRpcTimeout{2000};
        brpc::ChannelOptions options;
        options.max_retry = 0;
        options.timeout_ms = static_cast<int>(std::min(interval, kMaxRpcTimeout).count());
        options.connect_timeout_ms = options.timeout_ms;
        constexpr std::chrono::milliseconds kCheckInterval{250};
        std::shared_ptr<Topology> topology;
        auto next = Topology::Clock::time_point::min();
        std::map<std::string, Probe> probes;
        std::mutex mutex;
        std::unique_lock lock(mutex);
        std::condition_variable_any cv;
        while (!stop.stop_requested()) {
            auto current = leader();
            if (current != topology) {
                probes.clear();
                topology = std::move(current);
                next = Topology::Clock::time_point::min();
            }
            if (topology) {
                topology->check_heartbeats();
            }
            const auto now = Topology::Clock::now();
            if (topology && now >= next) {
                next = now + interval;
                const auto targets = topology->targets();
                std::erase_if(probes, [&](const auto& item) {
                    return !targets.contains(item.first) && item.second.idle();
                });
                for (const auto& [endpoint, role] : targets) {
                    auto [it, added] = probes.try_emplace(endpoint, leader, topology, endpoint);
                    if (added && !it->second.connect(options)) {
                        PLOG_ERROR(("desc", "Cannot open heartbeat channel")("endpoint", endpoint));
                        probes.erase(it);
                        continue;
                    }
                    it->second.start(role);
                }
            }
            const auto check = now + kCheckInterval;
            cv.wait_until(lock, stop, topology ? std::min(next, check) : check, [] {
                return false;
            });
        }
    });
}
} // namespace pain::yama
