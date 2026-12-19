#include <gflags/gflags.h>
#include <fmt/format.h>
#include "asura/asura_service_impl.h"
#include "common/cluster/server.h"
#include "common/rocksdb_store.h"

DEFINE_string(asura_listen_address, "127.0.0.1:8201", "Listen address of asura");
DEFINE_int32(idle_timeout_s,
             -1,
             "Connection will be closed if there is no "
             "read/write operations during the last `idle_timeout_s'");
DEFINE_int32(heartbeat_timeout_ms, 5000, "Offline threshold for member heartbeats");
DEFINE_string(log_level, "debug", "Log level");
DEFINE_string(data_path, "./data", "Path of data stored on");

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    pain::cluster::ServerRuntime runtime("asura", FLAGS_log_level);

    pain::common::RocksdbStorePtr store;
    auto status = pain::common::RocksdbStore::open(
        fmt::format("{}/topology", FLAGS_data_path).c_str(), &store, pain::common::RocksdbStore::Durability::kSyncWal);
    if (!status.ok()) {
        LOG(ERROR) << "Fail to open RocksdbStore";
        return -1;
    }

    pain::asura::Topology topology(store, std::chrono::milliseconds(FLAGS_heartbeat_timeout_ms));
    status = topology.load();
    if (!status.ok()) {
        LOG(ERROR) << "Failed to load topology: " << status;
        return -1;
    }
    pain::asura::AsuraServiceImpl asura_service_impl(topology);

    brpc::Server server;
    if (server.AddService(&asura_service_impl, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        LOG(ERROR) << "Fail to add service";
        return -1;
    }

    status = pain::cluster::start_server(server, FLAGS_asura_listen_address, FLAGS_idle_timeout_s);
    if (!status.ok()) {
        LOG(ERROR) << status;
        return 1;
    }

    server.RunUntilAskedToQuit();
    return 0;
}
