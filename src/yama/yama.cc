#include "yama/yama.h"

#include "common/rsm/container_op.h"

namespace pain::yama {
namespace {
namespace store = proto::yama::store;

class YamaOpFactory : public common::OpFactory {
public:
    common::OpPtr create(uint32_t op_type, int32_t version, common::RsmPtr rsm) override {
        if (static_cast<OpType>(op_type) != OpType::kUpdateCatalog) {
            return nullptr;
        }
        using Op = common::ContainerOp<Yama, store::UpdateCatalogRequest, store::UpdateCatalogResponse>;
        return new Op(version, op_type, rsm, {});
    }
};
} // namespace

common::OpFactory* Yama::op_factory() {
    static YamaOpFactory s_op_factory;
    return &s_op_factory;
}

Status Yama::validate_state(const common::Store& store) const {
    Catalog catalog;
    return _catalog.read(store, &catalog);
}

Status Yama::read_catalog(Catalog* catalog) const {
    auto status = _catalog.read(committed_store(), catalog);
    if (status.error_code() == PAIN_ERR_NOT_FOUND) {
        *catalog = _catalog.initial_catalog();
        return Status::OK();
    }
    return status;
}

common::ApplyResult Yama::process(int32_t version,
                                  const store::UpdateCatalogRequest* request,
                                  store::UpdateCatalogResponse*,
                                  int64_t index) {
    if (index <= 0) {
        return {Status(PAIN_ERR_INVALID_ARGUMENT, "Catalog updates require a Raft index"), true};
    }
    // Only committed plans reach this point. A malformed entry or a local
    // storage error must stop the replica before it can apply another index.
    return apply(version, index, [&](common::Store& store) {
        return common::ApplyResult::storage(_catalog.update(store, *request));
    });
}

} // namespace pain::yama
