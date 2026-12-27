#pragma once

#include <pain/proto/yama_store.pb.h>
#include <pain/status.h>
#include <vector>
#include "common/store.h"

namespace pain::yama {

// The committed records used to start a new leader session.
struct Catalog {
    proto::yama::store::ClusterMeta meta;
    std::vector<proto::yama::Node> nodes;
    std::vector<proto::yama::Pool> pools;
};

bool valid_node(const proto::yama::Node& node);
bool valid_pool_name(const std::string& name);

// Reads use the committed store. Updates share the Raft apply transaction.
class CatalogStore {
public:
    explicit CatalogStore(uint32_t cluster_id) : _cluster_id(cluster_id) {}

    Catalog initial_catalog() const;
    Status read(const common::Store& store, Catalog* catalog) const;
    Status update(common::Store& store, const proto::yama::store::UpdateCatalogRequest& update) const;

private:
    Status read_meta(const common::Store& store, proto::yama::store::ClusterMeta* meta) const;

    const uint32_t _cluster_id;
};

} // namespace pain::yama
