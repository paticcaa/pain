#include <gflags/gflags.h>
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>
#include "common/cluster/server.h"
#include "yama/yama_service_impl.h"

DEFINE_bool(pain_yama_create_if_missing, false, "Allow first deployment to initialize an empty catalog directory");
DEFINE_uint32(pain_yama_cluster_id, 0, "Nonzero cluster number assigned by the deployment manager");
DEFINE_string(pain_yama_data_path, "data", "Yama catalog directory");
DEFINE_string(pain_yama_listen_address, "127.0.0.1:8201", "Yama listen address");
DEFINE_int32(pain_yama_idle_timeout_s, -1, "Idle connection timeout in seconds (-1 disables it)");
DEFINE_int32(pain_yama_heartbeat_timeout_ms, 5000, "Offline threshold for member heartbeats");
DEFINE_string(pain_yama_log_level, "debug", "Log level");
DEFINE_validator(pain_yama_log_level, pain::common::set_log_level);

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    pain::common::ServerRuntime runtime("yama", FLAGS_pain_yama_log_level);

    if (FLAGS_pain_yama_heartbeat_timeout_ms <= 0) {
        LOG(ERROR) << "Heartbeat timeout must be positive";
        return 1;
    }
    const std::chrono::milliseconds timeout(FLAGS_pain_yama_heartbeat_timeout_ms);
    pain::yama::Topology topology{timeout, pain::yama::make_member_event_sink()};
    auto status =
        topology.open(FLAGS_pain_yama_data_path, FLAGS_pain_yama_cluster_id, FLAGS_pain_yama_create_if_missing);
    if (!status.ok()) {
        LOG(ERROR) << "Cannot open Yama catalog: " << status;
        return 1;
    }
    pain::yama::YamaServiceImpl yama_service_impl(topology);

    brpc::Server server;
    if (server.AddService(&yama_service_impl, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        LOG(ERROR) << "Fail to add service";
        return -1;
    }

    status = pain::common::start_server(server, FLAGS_pain_yama_listen_address, FLAGS_pain_yama_idle_timeout_s);
    if (!status.ok()) {
        LOG(ERROR) << status;
        return 1;
    }

    std::jthread monitor([&topology, timeout](std::stop_token stop) {
        using namespace std::chrono_literals;
        std::mutex mutex;
        std::unique_lock lock(mutex);
        std::condition_variable_any cv;
        while (!stop.stop_requested()) {
            cv.wait_for(lock, stop, std::min(timeout, 250ms), [] {
                return false;
            });
            if (!stop.stop_requested()) {
                topology.check_heartbeats();
            }
        }
    });
    server.RunUntilAskedToQuit();
    return 0;
}
