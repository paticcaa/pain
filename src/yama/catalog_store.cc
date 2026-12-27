#include "yama/catalog_store.h"

#include <format>
#include <set>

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

template <typename Record>
bool valid_record(const ClusterMeta& meta, std::string_view field, std::string_view value) {
    Record record;
    return record.ParseFromString(value) && record_field(meta, record) == field;
}

Status put(common::Store& store, std::string_view field, const google::protobuf::MessageLite& record) {
    std::string value;
    if (!record.SerializeToString(&value)) {
        return Status(PAIN_ERR_IO_ERROR, "Cannot encode Yama catalog record");
    }
    return store.hset(kCatalog, field, value);
}
} // namespace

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

Status CatalogStore::validate(const common::Store& store) const {
    ClusterMeta meta;
    auto status = read_meta(store, &meta);
    if (!status.ok()) {
        return status;
    }
    auto it = store.hgetall(kCatalog);
    for (; it->valid(); it->next()) {
        auto field = it->field();
        if (field == kMeta || (field.starts_with("node/") && valid_record<Node>(meta, field, it->value())) ||
            (field.starts_with("pool/") && valid_record<Pool>(meta, field, it->value()))) {
            continue;
        }
        return Status(PAIN_ERR_INTERNAL, std::format("Invalid Yama catalog field '{}'", field));
    }
    return it->status();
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
