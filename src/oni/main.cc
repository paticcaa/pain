#include <gflags/gflags.h>
#include "common/cluster/heartbeat.h"
#include "common/cluster/server.h"
#include "oni/bank.h"
#include "oni/oni_service_impl.h"

DEFINE_string(pain_oni_listen_address, "127.0.0.1:8101", "ChunkServer (CS) listen address");
DEFINE_int32(pain_oni_idle_timeout_s, -1, "Idle connection timeout in seconds (-1 disables it)");
DEFINE_string(pain_oni_log_level, "debug", "Log level");
DEFINE_validator(pain_oni_log_level, pain::common::set_log_level);

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    pain::common::ServerRuntime runtime("oni", FLAGS_pain_oni_log_level);

    pain::common::Heartbeat heartbeat;
    auto status = heartbeat.configure(pain::proto::yama::CS, FLAGS_pain_oni_listen_address);
    if (!status.ok()) {
        LOG(ERROR) << status;
        return -1;
    }
    status = pain::oni::Bank::instance().load();
    if (!status.ok()) {
        LOG(ERROR) << "Failed to load bank";
        return -1;
    }

    pain::oni::OniServiceImpl oni_service_impl;

    brpc::Server server;
    if (server.AddService(&oni_service_impl, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        LOG(ERROR) << "Fail to add service";
        return -1;
    }

    status = heartbeat.run(server, FLAGS_pain_oni_idle_timeout_s);
    if (!status.ok()) {
        LOG(ERROR) << "Cannot join cluster: " << status;
        return 1;
    }
    return 0;
}
