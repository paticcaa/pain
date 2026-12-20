#include <braft/raft.h>
#include <gflags/gflags.h>
#include "asura/asura_service_impl.h"
#include "asura/rsm.h"
#include "common/cluster/heartbeat.h"
#include "common/cluster/server.h"

DEFINE_string(pain_asura_listen_address, "127.0.0.1:8001", "MetaServer (MS) listen address");
DEFINE_string(pain_asura_data_path, "./data", "Partition data directory");
DEFINE_int32(pain_asura_raft_election_timeout_ms, 5000, "Raft election timeout in milliseconds");
DEFINE_int32(pain_asura_idle_timeout_s, -1, "Idle connection timeout in seconds (-1 disables it)");
DEFINE_string(pain_asura_log_level, "debug", "Log level");
DEFINE_validator(pain_asura_log_level, pain::common::set_log_level);

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    pain::common::ServerRuntime runtime("asura", FLAGS_pain_asura_log_level);

    pain::asura::PartitionManager partitions(
        FLAGS_pain_asura_listen_address, FLAGS_pain_asura_data_path, FLAGS_pain_asura_raft_election_timeout_ms);
    pain::common::Heartbeat heartbeat;
    auto status = heartbeat.configure(pain::proto::yama::MS, FLAGS_pain_asura_listen_address, &partitions);
    if (!status.ok()) {
        LOG(ERROR) << status;
        return 1;
    }
    pain::asura::AsuraServiceImpl asura_service_impl(partitions);
    brpc::Server server;

    if (server.AddService(&asura_service_impl, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        LOG(ERROR) << "Fail to add service";
        return -1;
    }

    if (braft::add_service(&server, FLAGS_pain_asura_listen_address.c_str()) != 0) {
        LOG(ERROR) << "Fail to add raft service";
        return -1;
    }

    status = heartbeat.run(server, FLAGS_pain_asura_idle_timeout_s);
    if (!status.ok()) {
        LOG(ERROR) << "Cannot join cluster: " << status;
        return 1;
    }
    return 0;
}
