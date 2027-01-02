#include <gflags/gflags.h>
#include "common/cluster/server.h"
#include "oni/bank.h"
#include "oni/disks.h"
#include "oni/oni_service_impl.h"

DEFINE_string(pain_oni_listen_address, "127.0.0.1:8101", "Oni listen address");
DEFINE_uint32(pain_oni_cluster_id, 0, "Cluster ID");
DEFINE_uint32(pain_oni_id, 0, "Registered Oni ID");
DEFINE_int32(pain_oni_idle_timeout_s, -1, "Idle connection timeout in seconds (-1 disables it)");
DEFINE_string(pain_oni_store, "memory://", "Chunk store URI (memory:// or local://path)");
DEFINE_string(pain_oni_log_level, "debug", "Log level");
DEFINE_validator(pain_oni_log_level, pain::common::set_log_level);

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    pain::common::ServerRuntime runtime("oni", FLAGS_pain_oni_log_level);

    if (FLAGS_pain_oni_cluster_id == 0 || FLAGS_pain_oni_id == 0) {
        LOG(ERROR) << "Nonzero cluster and Oni IDs are required";
        return 1;
    }
    pain::oni::Bank bank(
        pain::oni::Store::create(FLAGS_pain_oni_store.c_str()), FLAGS_pain_oni_cluster_id, FLAGS_pain_oni_id);
    auto status = bank.load();
    if (!status.ok()) {
        LOG(ERROR) << "Failed to load bank: " << status;
        return -1;
    }

    pain::oni::MemoryDisks disks(FLAGS_pain_oni_cluster_id, FLAGS_pain_oni_id);
    pain::oni::OniServiceImpl oni_service_impl(bank, disks);

    brpc::Server server;
    if (server.AddService(&oni_service_impl, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        LOG(ERROR) << "Fail to add service";
        return -1;
    }

    status = pain::common::start_server(server, FLAGS_pain_oni_listen_address, FLAGS_pain_oni_idle_timeout_s);
    if (!status.ok()) {
        LOG(ERROR) << status;
        return 1;
    }
    server.RunUntilAskedToQuit();
    return 0;
}
