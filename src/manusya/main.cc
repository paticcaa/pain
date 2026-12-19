#include <gflags/gflags.h>
#include "common/cluster/heartbeat.h"
#include "common/cluster/server.h"
#include "manusya/bank.h"
#include "manusya/manusya_service_impl.h"

DEFINE_string(manusya_listen_address, "127.0.0.1:8101", "Listen address of manusya");
DEFINE_int32(idle_timeout_s,
             -1,
             "Connection will be closed if there is no "
             "read/write operations during the last `idle_timeout_s'");
DEFINE_string(log_level, "debug", "Log level");

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    pain::cluster::ServerRuntime runtime("manusya", FLAGS_log_level);

    pain::cluster::Heartbeat heartbeat;
    auto status = heartbeat.configure(pain::proto::asura::CS, FLAGS_manusya_listen_address);
    if (!status.ok()) {
        LOG(ERROR) << status;
        return -1;
    }
    status = pain::manusya::Bank::instance().load();
    if (!status.ok()) {
        LOG(ERROR) << "Failed to load bank";
        return -1;
    }

    pain::manusya::ManusyaServiceImpl manusya_service_impl;

    brpc::Server server;
    if (server.AddService(&manusya_service_impl, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        LOG(ERROR) << "Fail to add service";
        return -1;
    }

    status = heartbeat.run(server, FLAGS_idle_timeout_s);
    if (!status.ok()) {
        LOG(ERROR) << "Cannot join cluster: " << status;
        return 1;
    }
    return 0;
}
