#include "yama/topology.h"

#include <butil/endpoint.h>
#include <butil/time.h>
#include <pain/base/plog.h>
#include <pain/base/uuid.h>
#include <algorithm>
#include <limits>
#include <vector>
#include "common/cluster/range.h"

namespace pain::yama {
namespace {
using namespace proto::yama;

constexpr uint32_t DEFAULT_REPLICAS = 3;
constexpr size_t MAX_NAME_LENGTH = 48;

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
                 uint32_t last_id,
                 std::vector<Candidate> candidates,
                 Pool* pool) {
    if (candidates.size() < replicas) {
        return Status(
            PAIN_ERR_FAILED_PRECONDITION, "Need %u distinct online MS nodes, have %zu", replicas, candidates.size());
    }
    if (keys.size() - 1 > std::numeric_limits<uint32_t>::max() - last_id) {
        return Status(PAIN_ERR_RESOURCE_EXHAUSTED, "Partition IDs exhausted");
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

Topology::Topology(std::chrono::milliseconds timeout, Now now) :
    _cluster_id(UUID::generate().str()),
    _timeout(timeout),
    _now(std::move(now)) {}

Status Topology::register_node(const Node& node) {
    if (node.role() != MS && node.role() != CS) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Expected an MS or CS");
    }
    butil::EndPoint endpoint;
    if (butil::str2endpoint(node.endpoint().c_str(), &endpoint) != 0 || endpoint.port <= 0 ||
        endpoint.ip == butil::IP_ANY || node.endpoint() != butil::endpoint2str(endpoint).c_str()) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid node endpoint");
    }

    std::lock_guard lock(_mutex);
    const auto [it, inserted] = _members.try_emplace(node.endpoint(), node.role());
    if (it->second.role != node.role()) {
        return Status(PAIN_ERR_ALREADY_EXISTS, "Endpoint already registered with a different role");
    }
    if (inserted) {
        PLOG_INFO(("desc", "registered node")("role", Role_Name(node.role()))("endpoint", node.endpoint()));
    }
    return Status::OK();
}

Status Topology::heartbeat(const HeartbeatRequest& request, HeartbeatResponse* response) {
    response->clear_assignments();
    if (request.cluster_id() != _cluster_id) {
        return Status(PAIN_ERR_STALE, "RootServer has restarted");
    }
    const auto& node = request.node();
    std::lock_guard lock(_mutex);
    auto it = _members.find(node.endpoint());
    if (it == _members.end() || it->second.role != node.role()) {
        return Status(PAIN_ERR_PERMISSION_DENIED, "Unregistered node or incorrect role");
    }

    auto& member = it->second;
    const auto& assignments = member.assignments;
    Observation current;
    for (const auto& report : request.replicas()) {
        if (!assignments.contains(report.partition_id())) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Node reported an unassigned partition");
        }
        if (!current.replicas.emplace(report.partition_id(), report.leader()).second) {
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
    current.expiration = _now() + _timeout;
    current.last_heartbeat_ms = butil::gettimeofday_ms();
    member.last = std::move(current);
    return Status::OK();
}

Status Topology::initialize() {
    std::lock_guard lock(_mutex);
    if (_initialized) {
        return Status::OK();
    }
    bool ms = false;
    bool cs = false;
    const auto now = _now();
    for (const auto& [endpoint, member] : _members) {
        if (!member.online(now)) {
            return Status(PAIN_ERR_UNAVAILABLE, "Waiting for heartbeat from %s", endpoint.c_str());
        }
        ms |= member.role == MS;
        cs |= member.role == CS;
    }
    if (!ms || !cs) {
        return Status(PAIN_ERR_UNAVAILABLE, "Initialization requires both MS and CS members");
    }
    _initialized = true;
    return Status::OK();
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
            auto it = member.last.replicas.find(part.id());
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
    response->set_cluster_id(_cluster_id);
    response->set_initialized(_initialized);
    for (const auto& [endpoint, member] : _members) {
        auto* result = response->add_nodes();
        result->mutable_node()->set_endpoint(endpoint);
        result->mutable_node()->set_role(member.role);
        result->set_last_heartbeat_ms(member.last.last_heartbeat_ms);
        if (member.online(now)) {
            const auto& replicas = member.last.replicas;
            result->set_online(true);
            result->set_replica_count(replicas.size());
            result->set_leader_count(std::ranges::count_if(replicas, [](const auto& r) {
                return r.second;
            }));
        }
    }
    for (const auto& [name, pool] : _pools) {
        describe_pool(pool, now, response->add_pools());
    }
}

Status Topology::create_pool(const CreatePoolRequest& request, Pool* result) {
    if (!valid_name(request.name())) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid pool name");
    }
    const uint32_t replicas = request.has_replica_count() ? request.replica_count() : DEFAULT_REPLICAS;
    if (replicas == 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Replica count must be positive");
    }
    std::vector<std::string> keys;
    auto status = boundaries(request, &keys);
    if (!status.ok()) {
        return status;
    }

    std::lock_guard lock(_mutex);
    if (!_initialized) {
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
        if (member.role == MS && member.online(now)) {
            candidates.push_back({endpoint, member.assignments.size()});
        }
    }
    Pool plan;
    status = plan_pool(request.name(), replicas, keys, _last_partition_id, std::move(candidates), &plan);
    if (!status.ok()) {
        return status;
    }
    const auto& pool = _pools.emplace(request.name(), std::move(plan)).first->second;
    for (const auto& part : pool.partitions()) {
        _last_partition_id = part.id();
        for (const auto& peer : part.peers()) {
            _members.at(peer).assignments.emplace(part.id(), &part);
        }
    }
    describe_pool(pool, now, result);
    return Status::OK();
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
