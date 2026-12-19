#include <braft/raft.h>
#include <gflags/gflags.h>
#include "common/cluster/heartbeat.h"
#include "common/cluster/server.h"
#include "deva/deva_service_impl.h"
#include "deva/rsm.h"

DEFINE_string(deva_listen_address, "127.0.0.1:8001", "MS listen address");
DEFINE_string(deva_data_path, "./data", "Partition data directory");
DEFINE_int32(deva_raft_election_timeout_ms, 5000, "Raft election timeout in milliseconds");
DEFINE_int32(deva_idle_timeout_s, -1, "Idle connection timeout in seconds (-1 disables it)");
DEFINE_string(deva_log_level, "debug", "Log level");

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    pain::cluster::ServerRuntime runtime("deva", FLAGS_deva_log_level);

    pain::deva::PartitionManager partitions(
        FLAGS_deva_listen_address, FLAGS_deva_data_path, FLAGS_deva_raft_election_timeout_ms);
    pain::cluster::Heartbeat heartbeat;
    auto status = heartbeat.configure(pain::proto::asura::MS, FLAGS_deva_listen_address, &partitions);
    if (!status.ok()) {
        LOG(ERROR) << status;
        return 1;
    }
    pain::deva::DevaServiceImpl deva_service_impl(partitions);
    brpc::Server server;

    if (server.AddService(&deva_service_impl, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        LOG(ERROR) << "Fail to add service";
        return -1;
    }

    if (braft::add_service(&server, FLAGS_deva_listen_address.c_str()) != 0) {
        LOG(ERROR) << "Fail to add raft service";
        return -1;
    }

    status = heartbeat.run(server, FLAGS_deva_idle_timeout_s);
    if (!status.ok()) {
        LOG(ERROR) << "Cannot join cluster: " << status;
        return 1;
    }
    return 0;
}
