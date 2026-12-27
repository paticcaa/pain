#pragma once

#include "common/rsm/txn_container.h"
#include "yama/catalog_store.h"

namespace pain::yama {

enum class OpType : uint32_t {
    DEFINE_RSM_OP(1, UpdateCatalog, true),
};

class Yama : public common::TxnContainer {
public:
    static constexpr int32_t kOpVersion = 1;

    Yama(common::StorePtr store, uint32_t cluster_id) :
        TxnContainer(std::move(store), kOpVersion),
        _catalog(cluster_id) {}

    Status read_catalog(Catalog* catalog) const;
    common::ApplyResult process(int32_t version,
                                const proto::yama::store::UpdateCatalogRequest* request,
                                proto::yama::store::UpdateCatalogResponse* response,
                                int64_t index);
    common::OpFactory* op_factory() override;

private:
    Status validate_state(const common::Store& store) const override;
    const CatalogStore _catalog;
};

} // namespace pain::yama
