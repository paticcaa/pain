#include "yama/topology.h"

#include <butil/time.h>
#include <pain/base/plog.h>
#include <pain/base/scope_exit.h>
#include <algorithm>
#include <set>
#include <vector>
#include <fmt/ranges.h>
#include "common/cluster/range.h"

namespace pain::yama {
namespace {
using namespace proto::yama;
using store::UpdateCatalogRequest;

constexpr uint32_t kDefaultReplicas = 3;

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

} // namespace

Topology::Topology(Catalog catalog, Commit commit, std::chrono::milliseconds timeout, MemberEventSink emit, Now now) :
    _timeout(timeout),
    _emit(std::move(emit)),
    _now(std::move(now)),
    _replicate(std::move(commit)),
    _meta(std::move(catalog.meta)) {
    for (auto& node : catalog.nodes) {
        auto& member = _members[node.endpoint()];
        member.node = std::move(node);
    }
    for (auto& pool : catalog.pools) {
        install_pool(std::move(pool));
    }
}

Status Topology::commit(const UpdateCatalogRequest& update) {
    auto status = _replicate(update);
    if (status.ok() && update.has_meta()) {
        _meta = update.meta();
    }
    return status;
}

void Topology::install_pool(Pool pool) {
    // Plans are immutable. Assignment pointers refer to the stored partitions.
    auto& plan = _pools[pool.name()];
    plan = std::move(pool);
    for (const auto& part : plan.partitions()) {
        for (const auto& peer : part.peers()) {
            _members.at(peer).assignments.emplace(common::partition_key(part), &part);
        }
    }
}

Status Topology::register_node(const Node& node, Node* result) {
    if (!valid_node(node)) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid node role, endpoint or Oni configuration");
    }
    std::unique_lock lock(_mutex);
    if (!node.host().empty() && std::ranges::any_of(_members, [&](const auto& item) {
            const auto& other = item.second.node;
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

    UpdateCatalogRequest update;
    auto* member = update.add_nodes();
    auto previous = _members.end();
    if (node.id() != 0) {
        previous = std::ranges::find_if(_members, [&](const auto& item) {
            const auto& other = item.second.node;
            return other.role() == node.role() && other.id() == node.id();
        });
        if (previous == _members.end()) {
            return Status(PAIN_ERR_NOT_FOUND, "Unknown member ID");
        }
        const auto& old = previous->second;
        if (old.online(_now()) || !old.assignments.empty()) {
            return Status(PAIN_ERR_FAILED_PRECONDITION, "Stop the member and move its Raft replicas before rebinding");
        }
        if (!same_location(old.node, node)) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Rebinding cannot change the Oni location");
        }
        *member = old.node;
        member->set_endpoint(node.endpoint());
    } else {
        auto last = node.role() == ROLE_ASURA ? _meta.last_asura_id() : _meta.last_oni_id();
        if (last == UINT32_MAX) {
            return Status(PAIN_ERR_RESOURCE_EXHAUSTED, "Member IDs exhausted");
        }
        *member = node;
        member->clear_disks();
        member->set_id(last + 1);
        auto* meta = update.mutable_meta();
        *meta = _meta;
        if (node.role() == ROLE_ASURA) {
            meta->set_last_asura_id(member->id());
        } else {
            meta->set_last_oni_id(member->id());
        }
    }
    if (!node.disks().empty()) {
        auto status = common::merge_disks(node.disks(), member->mutable_disks());
        if (!status.ok()) {
            return status;
        }
    }
    auto status = commit(update);
    if (!status.ok()) {
        return status;
    }

    std::vector<MemberEvent> events;
    auto& registered = _members[node.endpoint()];
    registered.node = std::move(*member);
    if (previous != _members.end()) {
        previous->second.expire(_now(), events);
        registered.last.timed_out = previous->second.last.timed_out;
        _members.erase(previous);
    }
    PLOG_INFO(("desc", node.id() != 0 ? "rebound node" : "registered node")("role", Role_Name(registered.node.role()))(
        "id", registered.node.id())("endpoint", registered.node.endpoint()));
    if (result != nullptr) {
        *result = registered.node;
    }
    publish(lock, events);
    return Status::OK();
}

Status Topology::add_disk(const AddDiskRequest& request, Node* result) {
    std::lock_guard lock(_mutex);
    if (request.cluster_id() != _meta.cluster_id()) {
        return Status(PAIN_ERR_STALE, "Disk registration belongs to another cluster");
    }
    return add_disks_locked(request.oni_id(), request.disks(), result);
}

Status Topology::add_disks_locked(uint32_t oni_id, const common::DiskList& disks, Node* result) {
    auto it = std::ranges::find_if(_members, [&](const auto& item) {
        const auto& node = item.second.node;
        return node.role() == ROLE_ONI && node.id() == oni_id;
    });
    if (it == _members.end()) {
        return Status(PAIN_ERR_NOT_FOUND, "Unknown Oni ID %u", oni_id);
    }
    auto& oni = it->second.node;
    UpdateCatalogRequest update;
    auto* next = update.add_nodes();
    *next = oni;
    auto status = common::merge_disks(disks, next->mutable_disks());
    if (!status.ok()) {
        return status;
    }
    if (oni.disks_size() != next->disks_size()) {
        status = commit(update);
        if (!status.ok()) {
            return status;
        }
        oni = std::move(*next);
    }
    if (result != nullptr) {
        *result = oni;
    }
    return Status::OK();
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

std::map<std::string, Role> Topology::targets() {
    std::lock_guard lock(_mutex);
    std::map<std::string, Role> targets;
    for (const auto& [endpoint, member] : _members) {
        targets.emplace(endpoint, member.node.role());
    }
    return targets;
}

// The endpoint may have been rebound while the RPC was in flight.
Topology::Member* Topology::find_member(const std::string& endpoint, Role role, uint32_t cluster_id, uint32_t id) {
    auto it = _members.find(endpoint);
    if (cluster_id != _meta.cluster_id() || it == _members.end() || it->second.node.role() != role ||
        it->second.node.id() != id) {
        return nullptr;
    }
    return &it->second;
}

void Topology::refresh(std::unique_lock<bthread::Mutex>& lock, Member& member, Observation current) {
    const auto& node = member.node;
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
}

Status Topology::observe(const std::string& endpoint,
                         const proto::asura::HeartbeatResponse& report,
                         proto::asura::AssignReplicasRequest* missing) {
    missing->Clear();
    std::unique_lock lock(_mutex);
    auto* member = find_member(endpoint, ROLE_ASURA, report.cluster_id(), report.asura_id());
    if (member == nullptr) {
        return Status(PAIN_ERR_STALE, "Unexpected Asura identity");
    }
    Observation current;
    for (const auto& replica : report.replicas()) {
        const common::PartitionKey id{report.cluster_id(), replica.pool_id(), replica.partition_id()};
        if (!member->assignments.contains(id)) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Node reported an unassigned partition");
        }
        if (!current.replicas.emplace(id, replica.leader()).second) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Duplicate replica report");
        }
    }
    if (current.replicas.size() != member->assignments.size()) {
        missing->set_cluster_id(_meta.cluster_id());
        missing->set_asura_id(member->node.id());
        for (const auto& [id, part] : member->assignments) {
            if (!current.replicas.contains(id)) {
                *missing->add_assignments() = *part;
            }
        }
    }
    refresh(lock, *member, std::move(current));
    return Status::OK();
}

Status Topology::observe(const std::string& endpoint, const proto::oni::HeartbeatResponse& report) {
    std::unique_lock lock(_mutex);
    auto* member = find_member(endpoint, ROLE_ONI, report.cluster_id(), report.oni_id());
    if (member == nullptr) {
        return Status(PAIN_ERR_STALE, "Unexpected Oni identity");
    }
    // An unknown disk must not hide the member or its other registered disks.
    std::set<uint32_t> reported;
    for (const auto& disk : report.disks()) {
        if (!common::valid_disk(disk)) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid disk number");
        }
        reported.insert(disk.index());
    }
    Observation current;
    for (const auto& disk : member->node.disks()) {
        if (reported.erase(disk.index()) != 0) {
            *current.disks.Add() = disk;
        }
    }
    refresh(lock, *member, std::move(current));
    if (!reported.empty()) {
        return Status(PAIN_ERR_NOT_FOUND,
                      fmt::format("Oni {} reported unregistered disks {}", report.oni_id(), fmt::join(reported, ",")));
    }
    return Status::OK();
}

Status Topology::initialize() {
    std::lock_guard lock(_mutex);
    if (_meta.initialized()) {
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
    UpdateCatalogRequest update;
    *update.mutable_meta() = _meta;
    update.mutable_meta()->set_initialized(true);
    return commit(update);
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
    response->set_cluster_id(_meta.cluster_id());
    response->set_initialized(_meta.initialized());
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
        describe_pool(pool, now, response->add_pools());
    }
}

Status Topology::create_pool(const CreatePoolRequest& request, Pool* result) {
    if (!valid_pool_name(request.name())) {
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
    if (!_meta.initialized()) {
        return Status(PAIN_ERR_UNAVAILABLE, "Cluster is not initialized");
    }
    const auto now = _now();
    if (auto it = _pools.find(request.name()); it != _pools.end()) {
        if (!matches(it->second, replicas, keys)) {
            return Status(PAIN_ERR_ALREADY_EXISTS,
                          "Pool '%s' already exists with a different configuration",
                          request.name().c_str());
        }
        describe_pool(it->second, now, result);
        return Status::OK();
    }

    std::vector<Candidate> candidates;
    for (const auto& [endpoint, member] : _members) {
        if (member.node.role() == ROLE_ASURA && member.online(now)) {
            candidates.push_back({endpoint, member.assignments.size()});
        }
    }
    if (_meta.last_pool_id() == UINT32_MAX) {
        return Status(PAIN_ERR_RESOURCE_EXHAUSTED, "Pool IDs exhausted");
    }
    UpdateCatalogRequest update;
    auto* meta = update.mutable_meta();
    *meta = _meta;
    meta->set_last_pool_id(_meta.last_pool_id() + 1);
    auto* pool = update.add_pools();
    status = plan_pool(
        request.name(), replicas, keys, meta->cluster_id(), meta->last_pool_id(), std::move(candidates), pool);
    if (!status.ok()) {
        return status;
    }
    status = commit(update);
    if (status.ok()) {
        install_pool(std::move(*pool));
        describe_pool(_pools.at(request.name()), _now(), result);
    }
    return status;
}

Status Topology::get_pool(const std::string& name, Pool* result) {
    std::lock_guard lock(_mutex);
    auto it = _pools.find(name);
    if (it == _pools.end()) {
        return Status(PAIN_ERR_NOT_FOUND, "Pool '%s' does not exist", name.c_str());
    }
    describe_pool(it->second, _now(), result);
    return Status::OK();
}

} // namespace pain::yama
