#include <gflags/gflags.h>
#include "common/cluster/server.h"
#include "yama/server.h"

DEFINE_bool(pain_yama_create_if_missing, false, "Allow first deployment to initialize an empty replica directory");
DEFINE_uint32(pain_yama_cluster_id, 0, "Nonzero cluster number assigned by the deployment manager");
DEFINE_string(pain_yama_data_path, "data", "Yama replica directory");
DEFINE_string(pain_yama_listen_address, "127.0.0.1:8201", "Yama listen address");
DEFINE_string(pain_yama_raft_peers, "", "Comma-separated Yama IP:port peers, default to the local address");
DEFINE_int32(pain_yama_idle_timeout_s, -1, "Idle connection timeout in seconds (-1 disables it)");
DEFINE_int32(pain_yama_heartbeat_interval_ms,
             pain::yama::YamaServer::kDefaultHeartbeatIntervalMs,
             "Interval between member probes on the leader");
DEFINE_int32(pain_yama_heartbeat_timeout_ms,
             pain::yama::YamaServer::kDefaultHeartbeatTimeoutMs,
             "Offline threshold for member heartbeats");
DEFINE_string(pain_yama_log_level, "debug", "Log level");
DEFINE_validator(pain_yama_log_level, pain::common::set_log_level);

int main(int argc, char* argv[]) {
    gflags::SetCommandLineOptionWithMode("raft_enable_leader_lease", "true", gflags::SET_FLAGS_DEFAULT);
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    pain::common::ServerRuntime runtime("yama", FLAGS_pain_yama_log_level);
    pain::yama::YamaServer server;
    auto status = server.start(
        {
            .cluster_id = FLAGS_pain_yama_cluster_id,
            .listen_address = FLAGS_pain_yama_listen_address,
            .peers = FLAGS_pain_yama_raft_peers,
            .data_path = FLAGS_pain_yama_data_path,
            .create_if_missing = FLAGS_pain_yama_create_if_missing,
            .idle_timeout_s = FLAGS_pain_yama_idle_timeout_s,
            .heartbeat_interval = std::chrono::milliseconds(FLAGS_pain_yama_heartbeat_interval_ms),
            .heartbeat_timeout = std::chrono::milliseconds(FLAGS_pain_yama_heartbeat_timeout_ms),
        },
        pain::yama::make_member_event_sink());
    if (!status.ok()) {
        LOG(ERROR) << "Cannot start Yama: " << status;
        return 1;
    }
    server.run();
    return 0;
}
