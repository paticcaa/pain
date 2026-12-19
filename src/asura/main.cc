#include <gflags/gflags.h>
#include "asura/asura_service_impl.h"
#include "common/cluster/server.h"

DEFINE_string(asura_listen_address, "127.0.0.1:8201", "Listen address of asura");
DEFINE_int32(asura_idle_timeout_s, -1, "Idle connection timeout in seconds (-1 disables it)");
DEFINE_int32(asura_heartbeat_timeout_ms, 5000, "Offline threshold for member heartbeats");
DEFINE_string(asura_log_level, "debug", "Log level");

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    pain::common::ServerRuntime runtime("asura", FLAGS_asura_log_level);

    if (FLAGS_asura_heartbeat_timeout_ms <= 0) {
        LOG(ERROR) << "Heartbeat timeout must be positive";
        return 1;
    }
    pain::asura::Topology topology{std::chrono::milliseconds(FLAGS_asura_heartbeat_timeout_ms)};
    pain::asura::AsuraServiceImpl asura_service_impl(topology);

    brpc::Server server;
    if (server.AddService(&asura_service_impl, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        LOG(ERROR) << "Fail to add service";
        return -1;
    }

    auto status = pain::common::start_server(server, FLAGS_asura_listen_address, FLAGS_asura_idle_timeout_s);
    if (!status.ok()) {
        LOG(ERROR) << status;
        return 1;
    }

    server.RunUntilAskedToQuit();
    return 0;
}
