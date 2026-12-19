#pragma once

#include "common/rsm/container.h"
#include "common/txn_store.h"
#include "deva/deva_op_factory.h"
#include "deva/namespace.h"

namespace pain::deva {

class Deva : public common::Container {
public:
    explicit Deva(common::StorePtr store) : _store(std::move(store)) {}

    Status load();
    Status save_snapshot(std::string_view path, std::vector<std::string>* files) override;
    Status load_snapshot(std::string_view path) override;
    common::OpFactory* op_factory() override {
        static DevaOpFactory s_op_factory;
        return &s_op_factory;
    }

    template <typename Request, typename Response>
    Status process(int32_t version, const Request* request, Response* response, int64_t index) {
        if (version != 1) {
            return Status(ENOTSUP, "Unsupported metadata operation version");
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
            return Status(EIO, "Cannot start metadata transaction");
        }
        auto status = execute(Namespace(*txn), *request, response);
        if (status.ok()) {
            status = txn->hset(kMeta, kAppliedIndex, std::to_string(index));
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
                          const proto::deva::store::CreateFileRequest& request,
                          proto::deva::store::CreateFileResponse* response);
    static Status execute(Namespace ns,
                          const proto::deva::store::CreateDirRequest& request,
                          proto::deva::store::CreateDirResponse* response);
    static Status execute(Namespace ns,
                          const proto::deva::store::GetFileInfoRequest& request,
                          proto::deva::store::GetFileInfoResponse* response);
    static Status execute(Namespace ns,
                          const proto::deva::store::ReadDirRequest& request,
                          proto::deva::store::ReadDirResponse* response);

    template <typename Request, typename Response>
    static Status execute(Namespace, const Request&, Response*) {
        return Status(ENOTSUP, "Unsupported metadata operation");
    }

    static constexpr std::string_view kMeta = "meta";
    static constexpr std::string_view kAppliedIndex = "applied_index";
    common::StorePtr _store;
    int64_t _applied_index = 0;
};

} // namespace pain::deva
