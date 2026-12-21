#pragma once

#include <pain/status.h>

#include "asura/asura_op_factory.h"
#include "asura/namespace.h"
#include "common/rsm/container.h"
#include "common/txn_store.h"

namespace pain::asura {

class Asura : public common::Container {
public:
    explicit Asura(common::StorePtr store) : _store(std::move(store)) {}

    Status load();
    Status save_snapshot(std::string_view path, std::vector<std::string>* files) override;
    Status load_snapshot(std::string_view path) override;
    common::OpFactory* op_factory() override {
        static AsuraOpFactory s_op_factory;
        return &s_op_factory;
    }

    template <typename Request, typename Response>
    Status process(int32_t version, const Request* request, Response* response, int64_t index) {
        if (version != 1) {
            return Status(PAIN_ERR_UNIMPLEMENTED, "Unsupported metadata operation version");
        }
        // Read-only operations run directly on the committed state.
        if (index == 0) {
            return execute(Namespace(*_store), *request, response);
        }
        if (index <= _applied_index) {
            return Status::OK();
        }

        auto txn = _store->begin_txn();
        if (!txn) {
            return Status(PAIN_ERR_IO_ERROR, "Cannot start metadata transaction");
        }
        auto status = execute(Namespace(*txn), *request, response);
        if (status.ok()) {
            status = txn->hset(META_KEY, APPLIED_INDEX_KEY, std::to_string(index));
        }
        if (!status.ok()) {
            txn->rollback();
            return status;
        }
        status = txn->commit();
        if (status.ok()) {
            _applied_index = index;
        }
        return status;
    }

private:
    static Status execute(Namespace ns,
                          const proto::asura::store::CreateFileRequest& request,
                          proto::asura::store::CreateFileResponse* response);
    static Status execute(Namespace ns,
                          const proto::asura::store::CreateDirRequest& request,
                          proto::asura::store::CreateDirResponse* response);
    static Status execute(Namespace ns,
                          const proto::asura::store::GetFileInfoRequest& request,
                          proto::asura::store::GetFileInfoResponse* response);
    static Status execute(Namespace ns,
                          const proto::asura::store::ReadDirRequest& request,
                          proto::asura::store::ReadDirResponse* response);

    template <typename Request, typename Response>
    static Status execute(Namespace, const Request&, Response*) {
        return Status(PAIN_ERR_UNIMPLEMENTED, "Unsupported metadata operation");
    }

    static constexpr std::string_view META_KEY = "meta";
    static constexpr std::string_view APPLIED_INDEX_KEY = "applied_index";
    common::StorePtr _store;
    int64_t _applied_index = 0;
};

} // namespace pain::asura
