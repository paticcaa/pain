#include <braft/raft.h>
#include <gflags/gflags.h>
#include "asura/asura_service_impl.h"
#include "asura/rsm.h"
#include "common/cluster/server.h"

DEFINE_string(pain_asura_listen_address, "127.0.0.1:8001", "Asura listen address");
DEFINE_uint32(pain_asura_cluster_id, 0, "Cluster ID");
DEFINE_uint32(pain_asura_id, 0, "Registered Asura ID");
DEFINE_string(pain_asura_data_path, "./data", "Partition data directory");
DEFINE_int32(pain_asura_raft_election_timeout_ms, 5000, "Raft election timeout in milliseconds");
DEFINE_int32(pain_asura_idle_timeout_s, -1, "Idle connection timeout in seconds (-1 disables it)");
DEFINE_string(pain_asura_log_level, "debug", "Log level");
DEFINE_validator(pain_asura_log_level, pain::common::set_log_level);

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    pain::common::ServerRuntime runtime("asura", FLAGS_pain_asura_log_level);

    if (FLAGS_pain_asura_cluster_id == 0 || FLAGS_pain_asura_id == 0) {
        LOG(ERROR) << "Nonzero cluster and Asura IDs are required";
        return 1;
    }
    const auto endpoint = pain::common::parse_member_endpoint(FLAGS_pain_asura_listen_address);
    if (!endpoint) {
        LOG(ERROR) << "Invalid Asura address: " << FLAGS_pain_asura_listen_address;
        return 1;
    }
    pain::asura::PartitionManager partitions(FLAGS_pain_asura_cluster_id,
                                             FLAGS_pain_asura_id,
                                             *endpoint,
                                             FLAGS_pain_asura_data_path,
                                             FLAGS_pain_asura_raft_election_timeout_ms);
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

    auto status = pain::common::start_server(server, FLAGS_pain_asura_listen_address, FLAGS_pain_asura_idle_timeout_s);
    if (!status.ok()) {
        LOG(ERROR) << status;
        return 1;
    }
    server.RunUntilAskedToQuit();
    return 0;
}
