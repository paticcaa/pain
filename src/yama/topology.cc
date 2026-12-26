#include "yama/topology.h"

#include <butil/endpoint.h>
#include <butil/time.h>
#include <pain/base/plog.h>
#include <pain/base/scope_exit.h>
#include <pain/base/uuid.h>
#include <rocksdb/db.h>
#include <algorithm>
#include <filesystem>
#include <set>
#include <vector>
#include <fmt/ranges.h>
#include "common/cluster/range.h"
#include "common/rocksdb_util.h"

namespace pain::yama {
namespace {
using namespace proto::yama;

constexpr uint32_t kCatalogVersion = 1;
constexpr char kCatalogKey[] = "catalog";
constexpr uint32_t kDefaultReplicas = 3;
constexpr size_t kMaxNameLength = 48;

bool valid_name(const std::string& name) {
    constexpr std::string_view kAlphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    return !name.empty() && name.size() <= kMaxNameLength && kAlphabet.contains(name.front()) &&
           std::ranges::all_of(name, [=](char c) {
               return kAlphabet.contains(c) || c == '_' || c == '-';
           });
}

Status boundaries(const CreatePoolRequest& request, std::vector<std::string>* keys) {
    if (request.split_keys_size() >= static_cast<int>(FileID::kMaxPartition)) {
        return Status(PAIN_ERR_RESOURCE_EXHAUSTED, "Partition IDs exhausted");
    }
    // Empty endpoints denote unbounded ranges. Interior keys are exclusive upper bounds.
    keys->emplace_back();
    if (request.split_keys().empty()) {
        constexpr std::string_view kAlphabet = "0123456789abcdefghijklmnopqrstuvwxyz";
        constexpr size_t kInitialPartitions = 12;
        for (size_t i = 1; i < kInitialPartitions; ++i) {
            keys->push_back(std::string("/") + kAlphabet[kAlphabet.size() * i / kInitialPartitions]);
        }
    } else {
        for (const auto& key : request.split_keys()) {
            if (key <= keys->back() || !common::valid_split_key(key)) {
                return Status(PAIN_ERR_INVALID_ARGUMENT,
                              "Split keys must be strictly increasing absolute path prefixes");
            }
            keys->push_back(key);
        }
    }
    keys->emplace_back();
    return Status::OK();
}

bool matches(const Pool& pool, uint32_t replicas, const std::vector<std::string>& keys) {
    return pool.replica_count() == replicas && pool.partitions().size() + 1U == keys.size() &&
           std::equal(
               pool.partitions().begin(), pool.partitions().end(), keys.begin(), [](const auto& part, const auto& key) {
                   return part.start_key() == key;
               });
}

struct Candidate {
    std::string endpoint;
    size_t load;
};

Status plan_pool(const std::string& name,
                 uint32_t replicas,
                 const std::vector<std::string>& keys,
                 uint32_t cluster_id,
                 uint32_t pool_id,
                 std::vector<Candidate> candidates,
                 Pool* pool) {
    if (candidates.size() < replicas) {
        return Status(PAIN_ERR_FAILED_PRECONDITION,
                      "Need %u distinct online Asura instances, have %zu",
                      replicas,
                      candidates.size());
    }
    pool->set_cluster_id(cluster_id);
    pool->set_id(pool_id);
    pool->set_name(name);
    pool->set_replica_count(replicas);
    for (size_t i = 1; i < keys.size(); ++i) {
        auto* part = pool->add_partitions();
        part->set_cluster_id(cluster_id);
        part->set_pool_id(pool_id);
        part->set_id(i);
        part->set_group(common::partition_key(*part).group());
        part->set_start_key(keys[i - 1]);
        part->set_end_key(keys[i]);
        std::ranges::stable_sort(candidates, {}, &Candidate::load);
        for (size_t j = 0; j < replicas; ++j) {
            part->add_peers(candidates[j].endpoint);
            ++candidates[j].load;
        }
    }
    return Status::OK();
}

bool same_location(const Node& a, const Node& b) {
    return a.host() == b.host() && a.rack() == b.rack() && a.region() == b.region() && a.zone() == b.zone();
}

bool valid_node(const Node& node) {
    if (node.role() == ROLE_ASURA && (!node.host().empty() || !node.disks().empty())) {
        return false;
    }
    if (node.host().empty() && (!node.rack().empty() || !node.region().empty() || !node.zone().empty())) {
        return false;
    }
    butil::EndPoint endpoint;
    return (node.role() == ROLE_ASURA || node.role() == ROLE_ONI) &&
           butil::str2endpoint(node.endpoint().c_str(), &endpoint) == 0 && endpoint.port > 0 &&
           endpoint.ip != butil::IP_ANY && node.endpoint() == butil::endpoint2str(endpoint).c_str();
}

bool valid_catalog(const Catalog& catalog) {
    std::set<std::string> endpoints;
    std::set<std::pair<Role, uint32_t>> ids;
    std::set<std::string> servers;
    for (const auto& node : catalog.nodes()) {
        auto last = node.role() == ROLE_ASURA ? catalog.last_asura_id() : catalog.last_oni_id();
        if (!valid_node(node) || !std::ranges::all_of(node.disks(), common::valid_disk) || node.id() == 0 ||
            node.id() > last || !endpoints.insert(node.endpoint()).second ||
            !ids.emplace(node.role(), node.id()).second) {
            return false;
        }
        if (node.role() == ROLE_ASURA) {
            servers.insert(node.endpoint());
        }
    }
    std::set<std::string> names;
    std::set<uint32_t> pools;
    std::set<common::PartitionKey> partitions;
    for (const auto& pool : catalog.pools()) {
        if (!catalog.initialized() || pool.cluster_id() != catalog.cluster_id() || pool.id() == 0 ||
            pool.id() > catalog.last_pool_id() || !valid_name(pool.name()) || !names.insert(pool.name()).second ||
            !pools.insert(pool.id()).second || pool.replica_count() == 0 || pool.partitions().empty() || pool.ready()) {
            return false;
        }
        std::string_view start;
        for (int i = 0; i < pool.partitions_size(); ++i) {
            const auto& part = pool.partitions(i);
            const auto key = common::partition_key(part);
            if (!key.valid() || key.cluster_id != catalog.cluster_id() || key.pool_id != pool.id() ||
                key.group() != part.group() || !partitions.insert(key).second || !common::valid_partition_range(part) ||
                part.start_key() != start || !part.leader().empty() || !part.active_peers().empty() ||
                static_cast<uint32_t>(part.peers_size()) != pool.replica_count()) {
                return false;
            }
            std::set<std::string> peers;
            for (const auto& peer : part.peers()) {
                if (!servers.contains(peer) || !peers.insert(peer).second) {
                    return false;
                }
            }
            start = part.end_key();
            if (start.empty() != (i + 1 == pool.partitions_size())) {
                return false;
            }
        }
    }
    return true;
}

} // namespace

Topology::Topology(std::chrono::milliseconds timeout, MemberEventSink emit, Now now) :
    _session_id(UUID::generate().str()),
    _timeout(timeout),
    _emit(std::move(emit)),
    _now(std::move(now)) {}

Topology::~Topology() = default;

Status Topology::open(const std::string& directory, uint32_t cluster_id, bool create_if_missing) {
    if (cluster_id == 0 || directory.empty()) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "A nonzero cluster ID and catalog directory are required");
    }
    // Only first deployment may initialize an empty directory. Never reset a
    // lost counter or reuse the old cluster number after catalog damage.
    std::error_code error;
    const bool exists = std::filesystem::exists(directory, error);
    const bool empty = !exists || std::filesystem::is_empty(directory, error);
    if (error) {
        return Status(PAIN_ERR_IO_ERROR, error.message());
    }
    if (empty && !create_if_missing) {
        return Status(PAIN_ERR_FAILED_PRECONDITION, "Missing Yama catalog. Restore it before restarting");
    }
    rocksdb::Options options;
    options.create_if_missing = empty;
    options.error_if_exists = empty;
    auto status = rocksdb::DB::Open(options, directory, &_db);
    if (!status.ok()) {
        return common::convert_to_pain_status(status);
    }
    std::string bytes;
    status = _db->Get({}, kCatalogKey, &bytes);
    Catalog state;
    if (status.IsNotFound()) {
        if (!empty) {
            return Status(PAIN_ERR_IO_ERROR, "Missing Yama catalog record");
        }
        state.set_cluster_id(cluster_id);
        state.set_version(kCatalogVersion);
        return commit(std::move(state));
    }
    if (!status.ok()) {
        return common::convert_to_pain_status(status);
    }
    if (!state.ParseFromString(bytes)) {
        return Status(PAIN_ERR_IO_ERROR, "Corrupt Yama catalog");
    }
    if (state.version() != kCatalogVersion) {
        return Status(PAIN_ERR_UNIMPLEMENTED, "Unsupported Yama catalog version");
    }
    if (state.cluster_id() != cluster_id) {
        return Status(PAIN_ERR_FAILED_PRECONDITION, "Catalog belongs to cluster %u", state.cluster_id());
    }
    if (!valid_catalog(state)) {
        return Status(PAIN_ERR_IO_ERROR, "Invalid Yama catalog");
    }
    install(std::move(state));
    return Status::OK();
}

Status Topology::commit(Catalog next) {
    // Membership and placement change infrequently. Keep their high-water marks
    // and plans in the same synced write, before publishing either to heartbeats.
    rocksdb::WriteOptions options;
    options.sync = true;
    auto status = _db->Put(options, kCatalogKey, next.SerializeAsString());
    if (!status.ok()) {
        return common::convert_to_pain_status(status);
    }
    install(std::move(next));
    return Status::OK();
}

void Topology::install(Catalog next) {
    auto previous = std::move(_members);
    _members.clear();
    _pools.clear();
    _catalog = std::move(next);
    for (const auto& node : _catalog.nodes()) {
        auto& member = _members[node.endpoint()];
        member.node = node;
        if (auto it = previous.find(node.endpoint()); it != previous.end() && it->second.node.id() == node.id()) {
            member.last = std::move(it->second.last);
        }
    }
    for (const auto& pool : _catalog.pools()) {
        _pools.emplace(pool.name(), &pool);
        for (const auto& part : pool.partitions()) {
            for (const auto& peer : part.peers()) {
                _members.at(peer).assignments.emplace(common::partition_key(part), &part);
            }
        }
    }
}

Status Topology::register_node(const Node& node, Node* result) {
    if (!valid_node(node)) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid node role, endpoint or Oni configuration");
    }
    std::unique_lock lock(_mutex);
    if (!node.host().empty() && std::ranges::any_of(_catalog.nodes(), [&](const Node& other) {
            return other.host() == node.host() && !same_location(other, node);
        })) {
        return Status(PAIN_ERR_ALREADY_EXISTS, "Host registered at another location");
    }
    if (auto it = _members.find(node.endpoint()); it != _members.end()) {
        const auto& existing = it->second.node;
        if (existing.role() != node.role() || (node.id() != 0 && existing.id() != node.id()) ||
            !same_location(existing, node)) {
            return Status(PAIN_ERR_ALREADY_EXISTS, "Endpoint already registered for another member");
        }
        if (!node.disks().empty()) {
            return add_disks_locked(existing.id(), node.disks(), result);
        }
        if (result != nullptr) {
            *result = existing;
        }
        return Status::OK();
    }

    Catalog next = _catalog;
    Node* member = nullptr;
    Member* previous = nullptr;
    if (node.id() != 0) {
        auto it = std::ranges::find_if(*next.mutable_nodes(), [&](const Node& item) {
            return item.role() == node.role() && item.id() == node.id();
        });
        if (it == next.nodes().end()) {
            return Status(PAIN_ERR_NOT_FOUND, "Unknown member ID");
        }
        previous = &_members.at(it->endpoint());
        if (previous->online(_now()) || !previous->assignments.empty()) {
            return Status(PAIN_ERR_FAILED_PRECONDITION, "Stop the member and move its Raft replicas before rebinding");
        }
        if (!same_location(*it, node)) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Rebinding cannot change the Oni location");
        }
        member = &*it;
        member->set_endpoint(node.endpoint());
    } else {
        auto last = node.role() == ROLE_ASURA ? next.last_asura_id() : next.last_oni_id();
        if (last == UINT32_MAX) {
            return Status(PAIN_ERR_RESOURCE_EXHAUSTED, "Member IDs exhausted");
        }
        member = next.add_nodes();
        *member = node;
        member->clear_disks();
        member->set_id(last + 1);
        if (node.role() == ROLE_ASURA) {
            next.set_last_asura_id(member->id());
        } else {
            next.set_last_oni_id(member->id());
        }
    }
    if (!node.disks().empty()) {
        auto status = common::merge_disks(node.disks(), member->mutable_disks());
        if (!status.ok()) {
            return status;
        }
    }
    // Rebinding can replace the old endpoint before the next timeout scan.
    std::vector<MemberEvent> events;
    if (previous != nullptr) {
        previous->expire(_now(), events);
    }
    const bool timed_out = previous != nullptr && previous->last.timed_out;
    auto status = commit(std::move(next));
    if (status.ok()) {
        auto& registered = _members.at(node.endpoint());
        registered.last.timed_out = timed_out;
        const auto& assigned = registered.node;
        PLOG_INFO(("desc", node.id() != 0 ? "rebound node" : "registered node")("role", Role_Name(assigned.role()))(
            "id", assigned.id())("endpoint", assigned.endpoint()));
        if (result != nullptr) {
            *result = assigned;
        }
    }
    publish(lock, events);
    return status;
}

Status Topology::add_disk(const AddDiskRequest& request, Node* result) {
    std::lock_guard lock(_mutex);
    if (request.cluster_id() != _catalog.cluster_id()) {
        return Status(PAIN_ERR_STALE, "Disk registration belongs to another cluster");
    }
    return add_disks_locked(request.oni_id(), request.disks(), result);
}

Status Topology::add_disks_locked(uint32_t oni_id, const common::DiskList& disks, Node* result) {
    Catalog next = _catalog;
    auto oni = std::ranges::find_if(*next.mutable_nodes(), [&](const Node& node) {
        return node.role() == ROLE_ONI && node.id() == oni_id;
    });
    if (oni == next.nodes().end()) {
        return Status(PAIN_ERR_NOT_FOUND, "Unknown Oni ID %u", oni_id);
    }
    const auto count = oni->disks_size();
    auto status = common::merge_disks(disks, oni->mutable_disks());
    if (!status.ok()) {
        return status;
    }
    const auto endpoint = oni->endpoint();
    if (count != oni->disks_size()) {
        status = commit(std::move(next));
    }
    if (status.ok() && result != nullptr) {
        *result = _members.at(endpoint).node;
    }
    return status;
}

void Topology::Member::expire(Clock::time_point now, std::vector<MemberEvent>& events) {
    if (last.last_heartbeat_ms != 0 && !last.timed_out && !online(now)) {
        last.timed_out = true;
        events.push_back({node.role(), node.id(), node.endpoint(), false});
    }
}

void Topology::publish(std::unique_lock<bthread::Mutex>& lock, const std::vector<MemberEvent>& events) {
    if (events.empty() || !_emit) {
        return;
    }
    // A recovery must not overtake its timeout. Waiting for the previous
    // batch releases the topology lock, just like logging and enqueueing.
    const auto batch = _issued_batches++;
    _published.wait(lock, [this, batch] {
        return _published_batches == batch;
    });
    lock.unlock();
    SCOPE_EXIT {
        lock.lock();
        ++_published_batches;
        _published.notify_all();
    };
    for (const auto& event : events) {
        _emit(event);
    }
}

void Topology::check_heartbeats() {
    std::vector<MemberEvent> events;
    std::unique_lock lock(_mutex);
    const auto now = _now();
    for (auto& [endpoint, member] : _members) {
        member.expire(now, events);
    }
    publish(lock, events);
}

Status Topology::heartbeat(const HeartbeatRequest& request, HeartbeatResponse* response) {
    response->clear_assignments();
    std::unique_lock lock(_mutex);
    if (request.cluster_id() != _catalog.cluster_id() || request.session_id() != _session_id) {
        return Status(PAIN_ERR_STALE, "Yama has restarted");
    }
    const auto& node = request.node();
    auto it = _members.find(node.endpoint());
    if (it == _members.end() || it->second.node.role() != node.role() || it->second.node.id() != node.id()) {
        return Status(PAIN_ERR_PERMISSION_DENIED, "Unregistered node or incorrect role");
    }

    auto& member = it->second;
    const auto& assignments = member.assignments;
    Observation current;
    for (const auto& report : request.replicas()) {
        const common::PartitionKey id{request.cluster_id(), report.pool_id(), report.partition_id()};
        if (!assignments.contains(id)) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Node reported an unassigned partition");
        }
        if (!current.replicas.emplace(id, report.leader()).second) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Duplicate replica report");
        }
    }
    if (current.replicas.size() != assignments.size()) {
        for (const auto& [id, part] : assignments) {
            if (!current.replicas.contains(id)) {
                *response->add_assignments() = *part;
            }
        }
    }
    if (!request.disks().empty() && node.role() != ROLE_ONI) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Only Oni can report disks");
    }
    // Oni reports its local inventory independently. An unknown disk
    // must not hide the member or other registered disks in this heartbeat.
    std::set<uint32_t> reported;
    for (const auto& disk : request.disks()) {
        if (!common::valid_disk(disk)) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid disk number");
        }
        reported.insert(disk.index());
    }
    for (const auto& disk : member.node.disks()) {
        if (reported.erase(disk.index()) != 0) {
            *current.disks.Add() = disk;
        }
    }
    const auto now = _now();
    std::vector<MemberEvent> events;
    member.expire(now, events);
    if (member.last.timed_out) {
        events.push_back({node.role(), node.id(), node.endpoint(), true});
    }
    current.expiration = now + _timeout;
    current.last_heartbeat_ms = butil::gettimeofday_ms();
    member.last = std::move(current);
    publish(lock, events);
    if (!reported.empty()) {
        return Status(PAIN_ERR_NOT_FOUND,
                      fmt::format("Oni {} reported unregistered disks {}", node.id(), fmt::join(reported, ",")));
    }
    return Status::OK();
}

Status Topology::initialize() {
    std::lock_guard lock(_mutex);
    if (_catalog.initialized()) {
        return Status::OK();
    }
    bool has_asura = false;
    bool has_oni = false;
    const auto now = _now();
    for (const auto& [endpoint, member] : _members) {
        if (!member.online(now)) {
            return Status(PAIN_ERR_UNAVAILABLE, "Waiting for heartbeat from %s", endpoint.c_str());
        }
        has_asura |= member.node.role() == ROLE_ASURA;
        has_oni |= member.node.role() == ROLE_ONI;
    }
    if (!has_asura || !has_oni) {
        return Status(PAIN_ERR_UNAVAILABLE, "Initialization requires both Asura and Oni instances");
    }
    Catalog next = _catalog;
    next.set_initialized(true);
    return commit(std::move(next));
}

void Topology::describe_pool(const Pool& plan, Clock::time_point now, Pool* result) const {
    *result = plan;
    result->set_ready(true);
    for (auto& part : *result->mutable_partitions()) {
        int leaders = 0;
        for (const auto& endpoint : part.peers()) {
            const auto& member = _members.at(endpoint);
            if (!member.online(now)) {
                continue;
            }
            auto it = member.last.replicas.find(common::partition_key(part));
            if (it != member.last.replicas.end()) {
                part.add_active_peers(endpoint);
                if (it->second) {
                    ++leaders;
                    part.set_leader(endpoint);
                }
            }
        }
        if (leaders != 1 || part.active_peers_size() <= part.peers_size() / 2) {
            part.clear_leader();
            result->set_ready(false);
        }
    }
}

void Topology::describe(GetClusterResponse* response) {
    response->Clear();
    std::lock_guard lock(_mutex);
    const auto now = _now();
    response->set_cluster_id(_catalog.cluster_id());
    response->set_session_id(_session_id);
    response->set_initialized(_catalog.initialized());
    for (const auto& [endpoint, member] : _members) {
        auto* result = response->add_nodes();
        *result->mutable_node() = member.node;
        result->set_last_heartbeat_ms(member.last.last_heartbeat_ms);
        if (member.online(now)) {
            const auto& replicas = member.last.replicas;
            result->set_online(true);
            result->set_replica_count(replicas.size());
            result->set_leader_count(std::ranges::count_if(replicas, [](const auto& r) {
                return r.second;
            }));
            *result->mutable_reported_disks() = member.last.disks;
        }
    }
    for (const auto& [name, pool] : _pools) {
        describe_pool(*pool, now, response->add_pools());
    }
}

Status Topology::create_pool(const CreatePoolRequest& request, Pool* result) {
    if (!valid_name(request.name())) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid pool name");
    }
    const uint32_t replicas = request.has_replica_count() ? request.replica_count() : kDefaultReplicas;
    if (replicas == 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Replica count must be positive");
    }
    std::vector<std::string> keys;
    auto status = boundaries(request, &keys);
    if (!status.ok()) {
        return status;
    }

    std::lock_guard lock(_mutex);
    if (!_catalog.initialized()) {
        return Status(PAIN_ERR_UNAVAILABLE, "Cluster is not initialized");
    }
    const auto now = _now();
    if (auto it = _pools.find(request.name()); it != _pools.end()) {
        if (!matches(*it->second, replicas, keys)) {
            return Status(PAIN_ERR_ALREADY_EXISTS,
                          "Pool '%s' already exists with a different configuration",
                          request.name().c_str());
        }
        describe_pool(*it->second, now, result);
        return Status::OK();
    }

    std::vector<Candidate> candidates;
    for (const auto& [endpoint, member] : _members) {
        if (member.node.role() == ROLE_ASURA && member.online(now)) {
            candidates.push_back({endpoint, member.assignments.size()});
        }
    }
    if (_catalog.last_pool_id() == UINT32_MAX) {
        return Status(PAIN_ERR_RESOURCE_EXHAUSTED, "Pool IDs exhausted");
    }
    Catalog next = _catalog;
    next.set_last_pool_id(_catalog.last_pool_id() + 1);
    status = plan_pool(request.name(),
                       replicas,
                       keys,
                       next.cluster_id(),
                       next.last_pool_id(),
                       std::move(candidates),
                       next.add_pools());
    if (!status.ok()) {
        return status;
    }
    status = commit(std::move(next));
    if (status.ok()) {
        describe_pool(*_pools.at(request.name()), _now(), result);
    }
    return status;
}

Status Topology::get_pool(const std::string& name, Pool* result) {
    std::lock_guard lock(_mutex);
    auto it = _pools.find(name);
    if (it == _pools.end()) {
        return Status(PAIN_ERR_NOT_FOUND, "Pool '%s' does not exist", name.c_str());
    }
    describe_pool(*it->second, _now(), result);
    return Status::OK();
}

} // namespace pain::yama
