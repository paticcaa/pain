#include "common/rsm/txn_container.h"

#include <charconv>
#include <string>
#include "common/txn_store.h"

namespace pain::common {
namespace {
constexpr std::string_view kMetaKey = "meta";
constexpr std::string_view kAppliedIndexKey = "applied_index";
} // namespace

Status TxnContainer::load() {
    std::string value;
    auto status = _store->hget(kMetaKey, kAppliedIndexKey, &value);
    if (!status.ok() && status.error_code() != PAIN_ERR_NOT_FOUND) {
        return status;
    }
    int64_t index = 0;
    if (status.ok()) {
        const auto* end = value.data() + value.size();
        auto [next, ec] = std::from_chars(value.data(), end, index);
        if (ec != std::errc() || next != end || index <= 0) {
            return Status(PAIN_ERR_INTERNAL, "Invalid applied index");
        }
    }
    auto state = validate_state(*_store);
    if (!state.ok() && state.error_code() != PAIN_ERR_NOT_FOUND) {
        return state;
    }
    // The first write creates both. Recovery must find both or neither.
    if (status.ok() != state.ok()) {
        return Status(PAIN_ERR_INTERNAL, "Incomplete state machine metadata");
    }
    _applied_index = index;
    return Status::OK();
}

ApplyResult TxnContainer::apply(int32_t version, int64_t index, std::move_only_function<ApplyResult(Store&)> execute) {
    if (version != _op_version) {
        return {Status(PAIN_ERR_UNIMPLEMENTED, "Unsupported operation version"), true};
    }
    // Read-only operations run directly on the committed state.
    if (index == 0) {
        return execute(*_store);
    }
    if (index <= _applied_index) {
        return {};
    }
    auto txn = _store->begin_txn();
    if (!txn) {
        return {Status(PAIN_ERR_IO_ERROR, "Cannot start state machine transaction"), true};
    }
    auto result = execute(*txn);
    if (!result.status.ok()) {
        auto rollback = txn->rollback();
        return rollback.ok() ? result : ApplyResult::storage(rollback);
    }
    auto status = txn->hset(kMetaKey, kAppliedIndexKey, std::to_string(index));
    if (status.ok()) {
        status = txn->commit();
    } else {
        txn->rollback();
    }
    if (status.ok()) {
        _applied_index = index;
    }
    return ApplyResult::storage(status);
}

Status TxnContainer::save_snapshot(std::string_view path, std::vector<std::string>* files) {
    return _store->check_point(std::string(path).c_str(), files);
}

Status TxnContainer::load_snapshot(std::string_view path) {
    auto status = _store->recover(std::string(path).c_str());
    return status.ok() ? load() : status;
}

} // namespace pain::common
