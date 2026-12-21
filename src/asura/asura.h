#pragma once

#include <pain/status.h>

#include "asura/asura_op_factory.h"
#include "asura/namespace.h"
#include "common/rsm/container.h"
#include "common/txn_store.h"

namespace pain::asura {

class Asura : public common::Container {
public:
    static constexpr int32_t OP_VERSION = 2;
    Asura(common::StorePtr store, common::PartitionKey partition) : _store(std::move(store)), _partition(partition) {}

    Status load();
    Status save_snapshot(std::string_view path, std::vector<std::string>* files) override;
    Status load_snapshot(std::string_view path) override;
    common::OpFactory* op_factory() override {
        static AsuraOpFactory s_op_factory;
        return &s_op_factory;
    }

    template <typename Request, typename Response>
    common::ApplyResult process(int32_t version, const Request* request, Response* response, int64_t index) {
        if (version != OP_VERSION) {
            return {Status(PAIN_ERR_UNIMPLEMENTED, "Unsupported metadata operation version"), true};
        }
        // Read-only operations run directly on the committed state.
        if (index == 0) {
            return execute(Namespace(*_store, _partition), *request, response);
        }
        if (index <= _applied_index) {
            return {};
        }

        auto txn = _store->begin_txn();
        if (!txn) {
            return {Status(PAIN_ERR_IO_ERROR, "Cannot start metadata transaction"), true};
        }
        auto result = execute(Namespace(*txn, _partition), *request, response);
        if (!result.status.ok()) {
            auto rollback = txn->rollback();
            return rollback.ok() ? result : common::ApplyResult::storage(rollback);
        }
        auto status = txn->hset(META_KEY, APPLIED_INDEX_KEY, std::to_string(index));
        if (status.ok()) {
            status = txn->commit();
        } else {
            txn->rollback();
        }
        if (status.ok()) {
            _applied_index = index;
        }
        return common::ApplyResult::storage(status);
    }

private:
    static common::ApplyResult execute(Namespace ns,
                                       const proto::asura::store::CreateFileRequest& request,
                                       proto::asura::store::CreateFileResponse* response);
    static common::ApplyResult execute(Namespace ns,
                                       const proto::asura::store::CreateDirRequest& request,
                                       proto::asura::store::CreateDirResponse* response);
    static common::ApplyResult execute(Namespace ns,
                                       const proto::asura::store::GetFileInfoRequest& request,
                                       proto::asura::store::GetFileInfoResponse* response);
    static common::ApplyResult execute(Namespace ns,
                                       const proto::asura::store::ReadDirRequest& request,
                                       proto::asura::store::ReadDirResponse* response);

    static common::ApplyResult execute(Namespace ns,
                                       const proto::asura::store::RemoveFileRequest& request,
                                       proto::asura::store::RemoveFileResponse* response);

    template <typename Request, typename Response>
    static common::ApplyResult execute(Namespace, const Request&, Response*) {
        return {Status(PAIN_ERR_UNIMPLEMENTED, "Unsupported metadata operation"), true};
    }

    static constexpr std::string_view META_KEY = "meta";
    static constexpr std::string_view APPLIED_INDEX_KEY = "applied_index";
    common::StorePtr _store;
    const common::PartitionKey _partition;
    int64_t _applied_index = 0;
};

} // namespace pain::asura
