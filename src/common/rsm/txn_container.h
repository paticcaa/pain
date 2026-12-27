#pragma once

#include <functional>
#include <string_view>
#include <utility>
#include "common/rsm/container.h"
#include "common/store.h"

namespace pain::common {

// Commits each Raft write and its applied index in one Store transaction.
class TxnContainer : public Container {
public:
    Status load();
    Status save_snapshot(std::string_view path, std::vector<std::string>* files) override;
    Status load_snapshot(std::string_view path) override;

protected:
    TxnContainer(StorePtr store, int32_t op_version) : _store(std::move(store)), _op_version(op_version) {}

    const Store& committed_store() const {
        return *_store;
    }

    // Return NOT_FOUND only before the first committed write.
    virtual Status validate_state(const Store& store) const = 0;

    // Index zero reads the committed store. Positive indexes run in a transaction.
    ApplyResult apply(int32_t version, int64_t index, std::move_only_function<ApplyResult(Store&)> execute);

private:
    StorePtr _store;
    const int32_t _op_version;
    int64_t _applied_index = 0;
};

} // namespace pain::common
