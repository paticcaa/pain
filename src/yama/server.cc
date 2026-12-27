#include "yama/server.h"

#include <gflags/gflags.h>
#include <algorithm>
#include <condition_variable>
#include <filesystem>
#include <ranges>
#include "common/cluster/server.h"
#include "common/rocksdb_store.h"
#include "common/rsm/bridge.h"
#include "yama/yama.h"
#include "yama/yama_service_impl.h"

namespace braft {
DECLARE_bool(raft_enable_leader_lease);
}

namespace pain::yama {
namespace {
using namespace std::chrono_literals;
using namespace proto::yama::store;
namespace fs = std::filesystem;

bool parse_peer(const std::string& text, butil::EndPoint* address) {
    return butil::str2endpoint(text.c_str(), address) == 0 && address->port > 0 && address->ip != butil::IP_ANY &&
           text == butil::endpoint2str(*address).c_str();
}

Status configure(const YamaServer::Options& options, butil::EndPoint* address, braft::NodeOptions* raft) {
    if (!braft::FLAGS_raft_enable_leader_lease) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Yama requires Raft leader leases on every peer");
    }
    if (options.cluster_id == 0 || options.data_path.empty() || options.heartbeat_timeout <= 0ms ||
        !parse_peer(options.listen_address, address)) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid cluster ID, directory, heartbeat timeout or Yama address");
    }
    const auto& peers = options.peers.empty() ? options.listen_address : options.peers;
    for (auto part : std::views::split(peers, ',')) {
        butil::EndPoint peer;
        if (!parse_peer(std::string(part.begin(), part.end()), &peer) ||
            !raft->initial_conf.add_peer(braft::PeerId(peer))) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid or duplicate Yama peer");
        }
    }
    if (!raft->initial_conf.contains(braft::PeerId(*address))) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Yama peers must include the local listen address");
    }
    raft->disable_cli = true;
    return Status::OK();
}

// Never bootstrap an empty group over another cluster or a damaged replica.
Status check_directory(const YamaServer::Options& options, const fs::path& base) {
    std::error_code ec;
    const bool empty = !fs::exists(options.data_path, ec) || fs::is_empty(options.data_path, ec);
    if (ec) {
        return Status(PAIN_ERR_IO_ERROR, ec.message());
    }
    if (empty) {
        return options.create_if_missing ?
                   Status::OK() :
                   Status(PAIN_ERR_FAILED_PRECONDITION, "Missing Yama data. Restore it before restarting");
    }
    if (!fs::is_regular_file(base / "db/CURRENT", ec) || !fs::is_regular_file(base / "log/log_meta", ec) ||
        !fs::is_directory(base / "raft_meta", ec) || !fs::is_directory(base / "snapshot", ec)) {
        return Status(
            PAIN_ERR_FAILED_PRECONDITION, "Missing or mismatched Yama replica in %s", options.data_path.c_str());
    }
    // A new peer may still be waiting for its first election. Once it has
    // Raft data, never let braft recreate a missing term and vote from scratch.
    if (!fs::is_regular_file(base / "raft_meta/raft_meta", ec)) {
        auto log = fs::directory_iterator(base / "log", ec);
        if (ec || !fs::is_empty(base / "snapshot", ec) || std::ranges::any_of(log, [](const auto& entry) {
                return entry.path().filename() != "log_meta";
            })) {
            return Status(PAIN_ERR_FAILED_PRECONDITION, "Missing Yama Raft term and vote");
        }
    }
    return Status::OK();
}

class Replica final : public common::Rsm {
public:
    Replica(const butil::EndPoint& address,
            const std::string& group,
            const braft::NodeOptions& raft,
            boost::intrusive_ptr<Yama> yama,
            const YamaServer::Options& options,
            MemberEventSink emit) :
        Rsm(address, group, raft, yama),
        _yama(*yama),
        _timeout(options.heartbeat_timeout),
        _emit(std::move(emit)) {}

    std::shared_ptr<Topology> leader() const {
        auto session = _session.load();
        return session && has_leader_lease() && session == _session.load() ? session : nullptr;
    }

    void on_leader_start(int64_t term) override {
        // braft serializes this callback with replay and snapshot installation.
        // Only the leader builds indexes and collects heartbeat observations.
        Catalog state;
        auto status = _yama.read_catalog(&state);
        if (!status.ok()) {
            LOG(ERROR) << "Cannot recover Yama leader state: " << status;
            shutdown();
            return;
        }
        auto commit = [this, term](const UpdateCatalogRequest& update) {
            UpdateCatalogResponse response;
            constexpr auto kType = static_cast<uint32_t>(OpType::kUpdateCatalog);
            return common::bridge<Yama>(kType, Yama::kOpVersion, this, update, &response, term).get();
        };
        _session.store(std::make_shared<Topology>(std::move(state), std::move(commit), _timeout, _emit));
        Rsm::on_leader_start(term);
    }

    void on_leader_stop(const butil::Status& status) override {
        _session.store(nullptr);
        Rsm::on_leader_stop(status);
    }

private:
    const Yama& _yama;
    std::chrono::milliseconds _timeout;
    MemberEventSink _emit;
    std::atomic<std::shared_ptr<Topology>> _session;
};

} // namespace

YamaServer::~YamaServer() {
    _monitor.request_stop();
    if (_server.IsRunning()) {
        _server.Stop(0);
    }
    if (_rsm) {
        _rsm->shutdown();
        _rsm->join();
    }
    _server.Join();
}

Status YamaServer::start(const Options& options, MemberEventSink emit) {
    butil::EndPoint address;
    braft::NodeOptions raft;
    auto status = configure(options, &address, &raft);
    if (!status.ok()) {
        return status;
    }
    const auto group = "yama-" + std::to_string(options.cluster_id);
    const auto base = fs::path(options.data_path) / group;
    status = check_directory(options, base);
    if (!status.ok()) {
        return status;
    }
    common::RocksdbStorePtr store;
    status = common::RocksdbStore::open((base / "db").c_str(), &store);
    if (!status.ok()) {
        return status;
    }
    boost::intrusive_ptr<Yama> yama = new Yama(store, options.cluster_id);
    status = yama->load();
    if (!status.ok()) {
        return status;
    }

    raft.log_uri = "local://" + (base / "log").string();
    raft.raft_meta_uri = "local://" + (base / "raft_meta").string();
    raft.snapshot_uri = "local://" + (base / "snapshot").string();
    boost::intrusive_ptr<Replica> replica = new Replica(address, group, raft, yama, options, std::move(emit));
    auto service = std::make_unique<YamaServiceImpl>([replica] {
        return replica->leader();
    });
    if (braft::add_service(&_server, address) != 0 ||
        _server.AddService(service.get(), brpc::SERVER_OWNS_SERVICE) != 0) {
        return Status(PAIN_ERR_INTERNAL, "Cannot register Yama RPC services");
    }
    auto* health = service.release();
    if (replica->start() != 0) {
        return Status(PAIN_ERR_IO_ERROR, "Cannot start Raft group %s", group.c_str());
    }
    _rsm = replica;
    status = common::start_server(_server, options.listen_address, options.idle_timeout_s, health);
    if (!status.ok()) {
        return status;
    }

    _monitor = std::jthread([replica, interval = std::min(options.heartbeat_timeout, 250ms)](std::stop_token stop) {
        std::mutex mutex;
        std::unique_lock lock(mutex);
        std::condition_variable_any cv;
        while (!stop.stop_requested()) {
            cv.wait_for(lock, stop, interval, [] {
                return false;
            });
            if (auto topology = replica->leader(); topology && !stop.stop_requested()) {
                topology->check_heartbeats();
            }
        }
    });
    return Status::OK();
}

} // namespace pain::yama
