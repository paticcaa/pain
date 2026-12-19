#include "asura/topology.h"

#include <butil/time.h>
#include <pain/base/plog.h>
#include <pain/base/uuid.h>
#include <algorithm>
#include <limits>
#include <set>
#include <vector>
#include "common/cluster/identity.h"
#include "common/cluster/range.h"

namespace pain::asura {
namespace {
using namespace proto::asura;

constexpr uint32_t DEFAULT_REPLICAS = 3;
constexpr size_t MAX_NAME_LENGTH = 48;
constexpr std::string_view CATALOG_NAMESPACE = "asura";
constexpr std::string_view CATALOG_KEY = "catalog";

bool valid_name(const std::string& name) {
    constexpr std::string_view alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    return !name.empty() && name.size() <= MAX_NAME_LENGTH && alphabet.contains(name.front()) &&
           std::ranges::all_of(name, [=](char c) {
               return alphabet.contains(c) || c == '_' || c == '-';
           });
}

Status boundaries(const CreatePoolRequest& request, std::vector<std::string>* keys) {
    // Empty endpoints denote unbounded ranges. Interior keys are exclusive upper bounds.
    keys->emplace_back();
    if (request.split_keys().empty()) {
        constexpr std::string_view alphabet = "0123456789abcdefghijklmnopqrstuvwxyz";
        constexpr size_t initial_partitions = 12;
        for (size_t i = 1; i < initial_partitions; ++i) {
            keys->push_back(std::string("/") + alphabet[alphabet.size() * i / initial_partitions]);
        }
    } else {
        for (const auto& key : request.split_keys()) {
            std::string normalized;
            auto status = cluster::normalize(key, &normalized);
            if (!status.ok() || normalized == "/" || key <= keys->back() ||
                (key != normalized && key != normalized + "/")) {
                return Status(EINVAL, "Split keys must be strictly increasing absolute path prefixes");
            }
            keys->push_back(key);
        }
    }
    keys->emplace_back();
    return Status::OK();
}

bool matches(const Identity& a, const Identity& b) {
    return a.cluster_id() == b.cluster_id() && a.node().id() == b.node().id() && a.node().role() == b.node().role() &&
           a.node().endpoint() == b.node().endpoint() && a.token() == b.token();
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
                 uint32_t last_id,
                 std::vector<Candidate> candidates,
                 Pool* pool) {
    if (candidates.size() < replicas) {
        return Status(ENOSPC, "Need %u distinct online MS nodes, have %zu", replicas, candidates.size());
    }
    if (keys.size() - 1 > std::numeric_limits<uint32_t>::max() - last_id) {
        return Status(EOVERFLOW, "Partition IDs exhausted");
    }
    pool->set_id(UUID::generate().str());
    pool->set_name(name);
    pool->set_replica_count(replicas);
    for (size_t i = 1; i < keys.size(); ++i) {
        auto* part = pool->add_partitions();
        part->set_id(++last_id);
        part->set_group(fmt::format("{}-{}", pool->id(), part->id()));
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

} // namespace

Topology::Topology(common::StorePtr store, std::chrono::milliseconds timeout, Now now) :
    _store(std::move(store)),
    _timeout(timeout),
    _now(std::move(now)) {}

Status Topology::State::index() {
    if (!UUID::valid(data.cluster_id()) || (!data.initialized() && !data.pools().empty())) {
        return Status(EBADMSG, "Invalid Asura catalog");
    }
    std::set<std::string_view> ids;
    for (const auto& identity : data.members()) {
        const auto& node = identity.node();
        if (!cluster::validate(identity).ok() || identity.cluster_id() != data.cluster_id() ||
            !ids.insert(node.id()).second || !members.emplace(node.endpoint(), Member{&identity, {}}).second) {
            return Status(EBADMSG, "Invalid member in Asura catalog");
        }
    }
    std::set<uint32_t> partitions;
    for (const auto& pool : data.pools()) {
        if (!valid_name(pool.name()) || !UUID::valid(pool.id()) || !pools.emplace(pool.name(), &pool).second ||
            !ids.insert(pool.id()).second || pool.partitions().empty() || pool.replica_count() == 0 || pool.ready()) {
            return Status(EBADMSG, "Invalid pool in Asura catalog");
        }
        std::string_view start;
        for (const auto& part : pool.partitions()) {
            const bool last = &part == &pool.partitions(pool.partitions_size() - 1);
            if (part.id() == 0 || !partitions.insert(part.id()).second ||
                part.group() != fmt::format("{}-{}", pool.id(), part.id()) || part.start_key() != start ||
                last != part.end_key().empty() || (!last && part.end_key() <= start) ||
                static_cast<uint32_t>(part.peers_size()) != pool.replica_count() || !part.active_peers().empty() ||
                !part.leader().empty()) {
                return Status(EBADMSG, "Invalid partition in Asura catalog");
            }
            last_id = std::max(last_id, part.id());
            start = part.end_key();
            for (const auto& peer : part.peers()) {
                auto it = members.find(peer);
                if (it == members.end() || it->second.identity->node().role() != MS) {
                    return Status(EBADMSG, "Partition assigned to unknown MS");
                }
                auto& assignments = it->second.assignments;
                if (!assignments.empty() && assignments.back() == &part) {
                    return Status(EBADMSG, "Duplicate MS in partition");
                }
                assignments.push_back(&part);
            }
        }
    }
    return Status::OK();
}

Status Topology::load() {
    if (_timeout.count() <= 0) {
        return Status(EINVAL, "Heartbeat timeout must be positive");
    }
    std::lock_guard lock(_mutex);
    Catalog data;
    std::string raw;
    auto status = _store->hget(CATALOG_NAMESPACE, CATALOG_KEY, &raw);
    if (status.error_code() == ENOENT) {
        data.set_cluster_id(UUID::generate().str());
        return publish(std::move(data));
    }
    if (!status.ok()) {
        return status;
    }
    if (!data.ParseFromString(raw)) {
        return Status(EBADMSG, "Invalid Asura catalog");
    }
    return publish(std::move(data), Change::kRestore);
}

Status Topology::publish(Catalog next, Change change) {
    auto state = std::make_unique<State>(std::move(next));
    auto status = state->index();
    if (!status.ok()) {
        return status;
    }
    if (change == Change::kCommit) {
        status = _store->hset(CATALOG_NAMESPACE, CATALOG_KEY, state->data.SerializeAsString());
        if (!status.ok()) {
            return status;
        }
    } else {
        _observations.clear();
    }
    _state = std::move(state);
    return Status::OK();
}

Status Topology::register_node(const Identity& identity) {
    auto status = cluster::validate(identity);
    if (!status.ok()) {
        return status;
    }
    std::lock_guard lock(_mutex);
    if (identity.cluster_id() != _state->data.cluster_id()) {
        return Status(EACCES, "Wrong cluster");
    }
    const auto& node = identity.node();
    for (const auto& member : _state->data.members()) {
        if (member.node().id() == node.id() || member.node().endpoint() == node.endpoint()) {
            return matches(member, identity) ? Status::OK() : Status(EEXIST, "Node ID or endpoint already registered");
        }
    }
    auto next = _state->data;
    *next.add_members() = identity;
    status = publish(std::move(next));
    if (status.ok()) {
        PLOG_INFO(("desc", "registered node")("role", Role_Name(node.role()))("endpoint", node.endpoint()));
    }
    return status;
}

Status Topology::heartbeat(const HeartbeatRequest& request, HeartbeatResponse* response) {
    const auto& identity = request.identity();
    const auto& node = identity.node();
    std::lock_guard lock(_mutex);
    const auto member = _state->members.find(node.endpoint());
    if (member == _state->members.end() || !matches(*member->second.identity, identity)) {
        return Status(EACCES, "Unregistered node or invalid identity");
    }

    Observation current;
    for (const auto& report : request.replicas()) {
        if (!current.replicas.emplace(report.partition_id(), report.leader()).second) {
            return Status(EINVAL, "Duplicate replica report");
        }
    }
    size_t confirmed = 0;
    for (const auto* part : member->second.assignments) {
        if (current.replicas.contains(part->id())) {
            ++confirmed;
        } else {
            *response->add_assignments() = *part;
        }
    }
    if (confirmed != current.replicas.size()) {
        response->clear_assignments();
        return Status(EINVAL, "Node reported an unassigned partition");
    }
    current.expiration = _now() + _timeout;
    current.last_heartbeat_ms = butil::gettimeofday_ms();
    _observations.insert_or_assign(node.endpoint(), std::move(current));
    return Status::OK();
}

const Topology::Observation* Topology::online(const std::string& endpoint, Clock::time_point now) const {
    auto it = _observations.find(endpoint);
    return it != _observations.end() && it->second.expiration > now ? &it->second : nullptr;
}

Status Topology::initialize(const std::string& cluster_id) {
    std::lock_guard lock(_mutex);
    if (cluster_id != _state->data.cluster_id()) {
        return Status(EACCES, "Wrong cluster");
    }
    if (_state->data.initialized()) {
        return Status::OK();
    }
    bool ms = false;
    bool cs = false;
    const auto now = _now();
    for (const auto& member : _state->data.members()) {
        if (online(member.node().endpoint(), now) == nullptr) {
            return Status(EAGAIN, "Waiting for heartbeat from %s", member.node().endpoint().c_str());
        }
        ms |= member.node().role() == MS;
        cs |= member.node().role() == CS;
    }
    if (!ms || !cs) {
        return Status(EAGAIN, "Initialization requires both MS and CS members");
    }
    auto next = _state->data;
    next.set_initialized(true);
    return publish(std::move(next));
}

void Topology::describe_pool(const Pool& plan, Clock::time_point now, Pool* result) const {
    *result = plan;
    result->set_ready(true);
    for (auto& part : *result->mutable_partitions()) {
        int leaders = 0;
        for (const auto& endpoint : part.peers()) {
            auto* observation = online(endpoint, now);
            if (observation == nullptr) {
                continue;
            }
            auto it = observation->replicas.find(part.id());
            if (it != observation->replicas.end()) {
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
    std::lock_guard lock(_mutex);
    const auto now = _now();
    response->set_cluster_id(_state->data.cluster_id());
    response->set_initialized(_state->data.initialized());
    for (const auto& member : _state->data.members()) {
        auto* result = response->add_nodes();
        *result->mutable_node() = member.node();
        const auto& endpoint = member.node().endpoint();
        auto it = _observations.find(endpoint);
        if (it != _observations.end()) {
            result->set_last_heartbeat_ms(it->second.last_heartbeat_ms);
        }
        if (const auto* live = online(endpoint, now)) {
            result->set_online(true);
            result->set_replica_count(live->replicas.size());
            result->set_leader_count(std::ranges::count_if(live->replicas, [](const auto& r) {
                return r.second;
            }));
        }
    }
    for (const auto& pool : _state->data.pools()) {
        describe_pool(pool, now, response->add_pools());
    }
}

Status Topology::create_pool(const CreatePoolRequest& request, Pool* result) {
    if (!valid_name(request.name())) {
        return Status(EINVAL, "Invalid pool name");
    }
    const uint32_t replicas = request.has_replica_count() ? request.replica_count() : DEFAULT_REPLICAS;
    if (replicas == 0) {
        return Status(EINVAL, "Replica count must be positive");
    }
    std::vector<std::string> keys;
    auto status = boundaries(request, &keys);
    if (!status.ok()) {
        return status;
    }

    std::lock_guard lock(_mutex);
    if (!_state->data.initialized()) {
        return Status(EAGAIN, "Cluster is not initialized");
    }
    const auto now = _now();
    if (auto it = _state->pools.find(request.name()); it != _state->pools.end()) {
        if (!matches(*it->second, replicas, keys)) {
            return Status(EEXIST, "Pool already exists with a different configuration");
        }
        describe_pool(*it->second, now, result);
        return Status::OK();
    }

    std::vector<Candidate> candidates;
    for (const auto& [endpoint, member] : _state->members) {
        const auto& node = member.identity->node();
        if (node.role() == MS && online(node.endpoint(), now) != nullptr) {
            candidates.push_back({node.endpoint(), member.assignments.size()});
        }
    }
    Pool plan;
    status = plan_pool(request.name(), replicas, keys, _state->last_id, std::move(candidates), &plan);
    if (!status.ok()) {
        return status;
    }
    auto next = _state->data;
    next.add_pools()->Swap(&plan);
    status = publish(std::move(next));
    if (status.ok()) {
        describe_pool(*_state->pools.at(request.name()), _now(), result);
    }
    return status;
}

Status Topology::get_pool(const std::string& name, Pool* result) {
    std::lock_guard lock(_mutex);
    auto it = _state->pools.find(name);
    if (it == _state->pools.end()) {
        return Status(ENOENT, "Pool does not exist");
    }
    describe_pool(*it->second, _now(), result);
    return Status::OK();
}

} // namespace pain::asura
