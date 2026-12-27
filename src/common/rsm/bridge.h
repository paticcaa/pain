#pragma once

#include <braft/raft.h>
#include <pain/base/future.h>
#include <pain/base/types.h>
#include <functional>
#include "common/rsm/container_op.h"
#include "common/rsm/op.h"
#include "common/rsm/rsm.h"

namespace pain::common {

// Pass the term that produced a leader-local plan so braft can reject it
// if the same replica has since been elected again.
template <typename ContainerType, typename Request, typename Response>
void bridge(uint32_t op_type,
            int32_t version,
            common::RsmPtr rsm,
            const Request& request,
            Response* response,
            std::move_only_function<void(Status)> cb,
            int64_t expected_term = -1) {
    OpPtr op =
        new ContainerOp<ContainerType, Request, Response>(version, op_type, rsm, request, response, std::move(cb));
    op->apply(expected_term);
}

// Future style
template <typename ContainerType, typename Request, typename Response>
Future<Status> bridge(uint32_t op_type,
                      int32_t version,
                      RsmPtr rsm,
                      const Request& request,
                      Response* response,
                      int64_t expected_term = -1) {
    Promise<Status> promise;
    auto future = promise.get_future();
    auto finish = [promise = std::move(promise)](Status status) mutable {
        promise.set_value(std::move(status));
    };
    bridge<ContainerType>(op_type, version, rsm, request, response, std::move(finish), expected_term);
    return future;
}

} // namespace pain::common
