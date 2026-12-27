#include "yama/catalog_store.h"

#include <butil/endpoint.h>
#include <algorithm>
#include <format>
#include <set>
#include "common/cluster/range.h"
#include "common/disk.h"

namespace pain::yama {
namespace {
using namespace proto::yama;
using proto::yama::Pool;
using store::ClusterMeta;
using store::UpdateCatalogRequest;

constexpr uint32_t kCatalogVersion = 1;
constexpr std::string_view kCatalog = "catalog";
constexpr std::string_view kMeta = "meta";

// Derive the field from the value on both write and recovery. An empty field
// means the record cannot belong to this catalog.
std::string record_field(const ClusterMeta& meta, const Node& node) {
    if (node.id() == 0) {
        return {};
    }
    if (node.role() == ROLE_ASURA && node.id() <= meta.last_asura_id()) {
        return std::format("node/asura/{}", node.id());
    }
    if (node.role() == ROLE_ONI && node.id() <= meta.last_oni_id()) {
        return std::format("node/oni/{}", node.id());
    }
    return {};
}

std::string record_field(const ClusterMeta& meta, const Pool& pool) {
    if (pool.cluster_id() != meta.cluster_id() || pool.id() == 0 || pool.id() > meta.last_pool_id() || pool.ready()) {
        return {};
    }
    for (const auto& part : pool.partitions()) {
        if (part.cluster_id() != meta.cluster_id() || part.pool_id() != pool.id() || !part.leader().empty() ||
            !part.active_peers().empty()) {
            return {};
        }
    }
    return std::format("pool/{}", pool.id());
}

// record_field already checked each record's identity and allocation bounds.
// Recovery also needs the references between those records to be consistent.
bool valid_catalog(const Catalog& catalog) {
    std::set<std::string> endpoints;
    std::set<std::string> servers;
    for (const auto& node : catalog.nodes) {
        if (!valid_node(node) || !std::ranges::all_of(node.disks(), common::valid_disk) ||
            !endpoints.insert(node.endpoint()).second) {
            return false;
        }
        if (node.role() == ROLE_ASURA) {
            servers.insert(node.endpoint());
        }
    }
    std::set<std::string> names;
    for (const auto& pool : catalog.pools) {
        if (!catalog.meta.initialized() || !valid_pool_name(pool.name()) || !names.insert(pool.name()).second ||
            pool.replica_count() == 0 || pool.partitions().empty()) {
            return false;
        }
        std::set<uint32_t> partitions;
        std::string_view start;
        for (int i = 0; i < pool.partitions_size(); ++i) {
            const auto& part = pool.partitions(i);
            const auto key = common::partition_key(part);
            if (!key.valid() || key.group() != part.group() || !partitions.insert(part.id()).second ||
                !common::valid_partition_range(part) || part.start_key() != start ||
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

Status put(common::Store& store, std::string_view field, const google::protobuf::MessageLite& record) {
    std::string value;
    if (!record.SerializeToString(&value)) {
        return Status(PAIN_ERR_IO_ERROR, "Cannot encode Yama catalog record");
    }
    return store.hset(kCatalog, field, value);
}
} // namespace

constexpr size_t kMaxNameLength = 48;

bool valid_pool_name(const std::string& name) {
    constexpr std::string_view kAlphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    return !name.empty() && name.size() <= kMaxNameLength && kAlphabet.contains(name.front()) &&
           std::ranges::all_of(name, [=](char c) {
               return kAlphabet.contains(c) || c == '_' || c == '-';
           });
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

Status CatalogStore::read_meta(const common::Store& store, ClusterMeta* meta) const {
    if (_cluster_id == 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "A nonzero cluster ID is required");
    }
    std::string value;
    auto status = store.hget(kCatalog, kMeta, &value);
    if (status.error_code() == PAIN_ERR_NOT_FOUND) {
        auto it = store.hgetall(kCatalog);
        if (it->valid()) {
            return Status(PAIN_ERR_INTERNAL, "Missing Yama catalog metadata");
        }
        return it->status().ok() ? status : it->status();
    }
    if (!status.ok()) {
        return status;
    }
    if (!meta->ParseFromString(value)) {
        return Status(PAIN_ERR_INTERNAL, "Corrupt Yama metadata");
    }
    if (meta->version() != kCatalogVersion) {
        return Status(PAIN_ERR_UNIMPLEMENTED, "Unsupported Yama catalog version");
    }
    if (meta->cluster_id() != _cluster_id) {
        return Status(PAIN_ERR_FAILED_PRECONDITION, "Catalog belongs to cluster %u", meta->cluster_id());
    }
    return Status::OK();
}

Catalog CatalogStore::initial_catalog() const {
    Catalog state;
    state.meta.set_cluster_id(_cluster_id);
    state.meta.set_version(kCatalogVersion);
    return state;
}

Status CatalogStore::read(const common::Store& store, Catalog* catalog) const {
    Catalog state;
    auto status = read_meta(store, &state.meta);
    if (!status.ok()) {
        return status;
    }
    auto it = store.hgetall(kCatalog);
    for (; it->valid(); it->next()) {
        auto field = it->field();
        auto decode = [&](auto& record) {
            return record.ParseFromString(it->value()) && record_field(state.meta, record) == field;
        };
        if (field == kMeta || (field.starts_with("node/") && decode(state.nodes.emplace_back())) ||
            (field.starts_with("pool/") && decode(state.pools.emplace_back()))) {
            continue;
        }
        return Status(PAIN_ERR_INTERNAL, std::format("Invalid Yama catalog field '{}'", field));
    }
    status = it->status();
    if (!status.ok()) {
        return status;
    }
    if (!valid_catalog(state)) {
        return Status(PAIN_ERR_INTERNAL, "Invalid Yama catalog");
    }
    *catalog = std::move(state);
    return Status::OK();
}

Status CatalogStore::update(common::Store& store, const UpdateCatalogRequest& update) const {
    ClusterMeta current;
    auto status = read_meta(store, &current);
    if (!status.ok() && (status.error_code() != PAIN_ERR_NOT_FOUND || !update.has_meta())) {
        return status;
    }
    const auto& meta = update.has_meta() ? update.meta() : current;
    if (update.has_meta()) {
        if (meta.cluster_id() != _cluster_id || meta.version() != kCatalogVersion ||
            meta.last_asura_id() < current.last_asura_id() || meta.last_oni_id() < current.last_oni_id() ||
            meta.last_pool_id() < current.last_pool_id()) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid Yama metadata update");
        }
        status = put(store, kMeta, meta);
        if (!status.ok()) {
            return status;
        }
    }
    std::set<std::string> fields;
    auto add = [&](const auto& records) {
        for (const auto& record : records) {
            auto field = record_field(meta, record);
            if (field.empty() || !fields.insert(field).second) {
                return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid or duplicate Yama record");
            }
            auto result = put(store, field, record);
            if (!result.ok()) {
                return result;
            }
        }
        return Status::OK();
    };
    status = add(update.nodes());
    return status.ok() ? add(update.pools()) : status;
}

} // namespace pain::yama
