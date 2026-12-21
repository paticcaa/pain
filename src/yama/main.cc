#include <gflags/gflags.h>
#include "common/cluster/server.h"
#include "yama/yama_service_impl.h"

DEFINE_bool(pain_yama_create_if_missing, false, "Allow first deployment to initialize an empty catalog directory");
DEFINE_uint32(pain_yama_cluster_id, 0, "Nonzero cluster number assigned by the deployment manager");
DEFINE_string(pain_yama_data_path, "data", "RootServer catalog directory");
DEFINE_string(pain_yama_listen_address, "127.0.0.1:8201", "RootServer (RS) listen address");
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
    pain::yama::Topology topology{std::chrono::milliseconds(FLAGS_pain_yama_heartbeat_timeout_ms)};
    auto status =
        topology.open(FLAGS_pain_yama_data_path, FLAGS_pain_yama_cluster_id, FLAGS_pain_yama_create_if_missing);
    if (!status.ok()) {
        LOG(ERROR) << "Cannot open RootServer catalog: " << status;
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

    server.RunUntilAskedToQuit();
    return 0;
}
