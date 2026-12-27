#pragma once

#include <pain/proto/yama_store.pb.h>
#include <pain/status.h>
#include "common/store.h"

namespace pain::yama {

// Reads use the committed store. Updates share the Raft apply transaction.
class CatalogStore {
public:
    explicit CatalogStore(uint32_t cluster_id) : _cluster_id(cluster_id) {}

    Status validate(const common::Store& store) const;
    Status update(common::Store& store, const proto::yama::store::UpdateCatalogRequest& update) const;

private:
    Status read_meta(const common::Store& store, proto::yama::store::ClusterMeta* meta) const;

    const uint32_t _cluster_id;
};

} // namespace pain::yama
