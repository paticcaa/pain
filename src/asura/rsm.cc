#include "asura/rsm.h"

#include <pain/base/plog.h>
#include <algorithm>
#include <fmt/ranges.h>
#include "asura/asura.h"
#include "common/cluster/range.h"
#include "common/rocksdb_store.h"

DEFINE_bool(pain_asura_raft_disable_cli, false, "Disallow raft_cli access to this node");
DEFINE_int32(pain_asura_raft_snapshot_interval_s, 30, "Interval between snapshots in seconds");

namespace pain::asura {

PartitionManager::PartitionManager(std::string address, std::string data_path, int election_timeout_ms) :
    _address(std::move(address)),
    _data_path(std::move(data_path)),
    _election_timeout_ms(election_timeout_ms) {}

PartitionManager::~PartitionManager() {
    stop();
}

void PartitionManager::assign(const proto::Partition& partition) {
    std::lock_guard lock(_mutex);
    if (!_worker.joinable()) {
        _worker = std::jthread([this](std::stop_token stop) {
            run(stop);
        });
    }
    const auto key = common::partition_key(partition);
    if (!_replicas.contains(key) && _pending.try_emplace(key, partition).second) {
        _queued.notify_one();
    }
}

void PartitionManager::run(std::stop_token stop) {
    std::unique_lock lock(_mutex);
    while (_queued.wait(lock, stop, [this] {
        return !_pending.empty();
    }) && !stop.stop_requested()) {
        // Leave the ID pending during I/O so repeated heartbeats cannot enqueue it twice.
        auto partition = _pending.begin()->second;
        lock.unlock();
        auto status = start_replica(partition);
        if (!status.ok()) {
            PLOG_ERROR(("desc", "failed to start partition")("group", partition.group())("error", status.error_str()));
        }
        lock.lock();
        _pending.erase(common::partition_key(partition));
    }
}

Status PartitionManager::start_replica(const proto::Partition& partition) {
    const auto& group = partition.group();
    const auto key = common::partition_key(partition);
    if (!key.valid() || group != key.group() || !common::valid_partition_range(partition)) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid partition assignment");
    }
    butil::EndPoint address;
    braft::NodeOptions options;
    if (butil::str2endpoint(_address.c_str(), &address) != 0 ||
        options.initial_conf.parse_from(fmt::format("{}", fmt::join(partition.peers(), ","))) != 0 ||
        !options.initial_conf.contains(braft::PeerId(address)) ||
        options.initial_conf.size() != static_cast<size_t>(partition.peers_size())) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid Raft configuration for Asura %s", _address.c_str());
    }

    const auto base = fmt::format("{}/{}", _data_path, group);
    options.election_timeout_ms = _election_timeout_ms;
    options.node_owns_fsm = false;
    options.snapshot_interval_s = FLAGS_pain_asura_raft_snapshot_interval_s;
    options.log_uri = "local://" + base + "/log";
    options.raft_meta_uri = "local://" + base + "/raft_meta";
    options.snapshot_uri = "local://" + base + "/snapshot";
    options.disable_cli = FLAGS_pain_asura_raft_disable_cli;
    common::RocksdbStorePtr store;
    auto status = common::RocksdbStore::open((base + "/db").c_str(), &store);
    if (!status.ok()) {
        return status;
    }
    boost::intrusive_ptr<Asura> asura = new Asura(store, key);
    status = asura->load();
    if (!status.ok()) {
        return status;
    }
    common::RsmPtr rsm = new common::Rsm(address, group, options, asura);
    if (rsm->start() != 0) {
        return Status(PAIN_ERR_IO_ERROR, "Failed to start Raft group %s", group.c_str());
    }
    std::lock_guard lock(_mutex);
    _replicas.emplace(key, Replica{partition, std::move(rsm)});
    return Status::OK();
}

void PartitionManager::report(proto::yama::HeartbeatRequest* request) const {
    std::lock_guard lock(_mutex);
    for (const auto& [id, replica] : _replicas) {
        auto* report = request->add_replicas();
        report->set_pool_id(id.pool_id);
        report->set_partition_id(id.partition_id);
        report->set_leader(replica.rsm->is_leader());
    }
}

Status PartitionManager::find_leader_locked(common::PartitionKey key, const Replica** replica) const {
    if (!key.valid()) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid cluster, pool or partition ID");
    }
    auto it = _replicas.find(key);
    if (it == _replicas.end()) {
        return Status(PAIN_ERR_NOT_FOUND, "Partition %s is not hosted on this Asura instance", key.group().c_str());
    }
    if (!it->second.rsm->is_leader()) {
        return Status(PAIN_ERR_STALE, "Partition leader changed");
    }
    *replica = &it->second;
    return Status::OK();
}

Status PartitionManager::lookup(common::PartitionKey key, std::string_view path, common::RsmPtr* rsm) const {
    std::string normalized;
    auto status = common::normalize_path(path, &normalized);
    if (!status.ok() || normalized != path) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Expected a canonical absolute path");
    }
    std::lock_guard lock(_mutex);
    const Replica* replica = nullptr;
    status = find_leader_locked(key, &replica);
    if (!status.ok()) {
        return status;
    }
    if (!common::partition_contains(replica->partition, path)) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Path outside partition %s", key.group().c_str());
    }
    *rsm = replica->rsm;
    return Status::OK();
}

Status PartitionManager::lookup(const FileID& file, common::RsmPtr* rsm) const {
    std::lock_guard lock(_mutex);
    const Replica* replica = nullptr;
    auto status = find_leader_locked({file.cluster_id(), file.pool_id(), file.partition_id()}, &replica);
    if (status.ok()) {
        *rsm = replica->rsm;
    }
    return status;
}

void PartitionManager::stop() {
    if (_worker.joinable()) {
        _worker.request_stop();
        _worker.join();
    }
    std::map<common::PartitionKey, Replica> replicas;
    {
        std::lock_guard lock(_mutex);
        _pending.clear();
        replicas.swap(_replicas);
    }
    for (auto& [id, replica] : replicas) {
        replica.rsm->shutdown();
    }
    for (auto& [id, replica] : replicas) {
        replica.rsm->join();
    }
}

} // namespace pain::asura
