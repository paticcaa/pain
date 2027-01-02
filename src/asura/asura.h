#pragma once

#include <pain/status.h>

#include "asura/asura_op_factory.h"
#include "asura/namespace.h"
#include "asura/placement.h"
#include "common/rsm/txn_container.h"

namespace pain::asura {

class Asura : public common::TxnContainer {
public:
    static constexpr int32_t kOpVersion = 2;
    Asura(common::StorePtr store, common::PartitionKey partition) :
        TxnContainer(std::move(store), kOpVersion),
        _partition(partition) {}

    common::OpFactory* op_factory() override {
        static AsuraOpFactory s_op_factory;
        return &s_op_factory;
    }

    // A retry returns the committed successor in result and leaves next unset.
    Status prepare_allocation(const FileID& id,
                              PlacementPolicy* placement,
                              proto::asura::store::NewChunkRequest* op,
                              proto::ChunkInfo* result) const;
    Status prepare_allocation(const FileID& id,
                              PlacementPolicy* placement,
                              proto::asura::store::SealAndNewChunkRequest* op,
                              proto::ChunkInfo* result) const;

    template <typename Request, typename Response>
    common::ApplyResult process(int32_t version, const Request* request, Response* response, int64_t index) {
        return apply(version, index, [&](common::Store& store) {
            return execute(Namespace(store, _partition), *request, response);
        });
    }

private:
    Status validate_state(const common::Store& store) const override;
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
    static common::ApplyResult execute(Namespace ns,
                                       const proto::asura::store::NewChunkRequest& request,
                                       proto::asura::store::NewChunkResponse* response);
    static common::ApplyResult execute(Namespace ns,
                                       const proto::asura::store::CheckInChunkRequest& request,
                                       proto::asura::store::CheckInChunkResponse* response);
    static common::ApplyResult execute(Namespace ns,
                                       const proto::asura::store::SealAndNewChunkRequest& request,
                                       proto::asura::store::SealAndNewChunkResponse* response);

    template <typename Request, typename Response>
    static common::ApplyResult execute(Namespace, const Request&, Response*) {
        return {Status(PAIN_ERR_UNIMPLEMENTED, "Unsupported metadata operation"), true};
    }

    const common::PartitionKey _partition;
};

} // namespace pain::asura
