#pragma once

#include <pain/base/chunk_id.h>
#include <pain/proto/asura.pb.h>

namespace pain::common {

inline bool has_storage_options(const proto::asura::OpenOptions& options) {
    return options.redundancy_case() != proto::asura::OpenOptions::REDUNDANCY_NOT_SET || options.has_failure_domain();
}

inline Status validate_open_options(const proto::asura::OpenOptions& options) {
    if (!proto::asura::OpenMode_IsValid(options.mode()) ||
        !proto::asura::FailureDomain_IsValid(options.failure_domain())) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Unknown open mode or failure domain");
    }
    if (options.mode() != proto::asura::OPEN_MODE_CREATE && has_storage_options(options)) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Storage options require create mode");
    }
    if (options.has_replicas() && (options.replicas() == 0 || options.replicas() > ChunkID::kMaxReplicas)) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid replica count");
    }
    if (options.has_erasure_coding()) {
        const auto& ec = options.erasure_coding();
        if (ec.k() == 0 || ec.m() == 0 || uint64_t{ec.k()} + ec.m() > ChunkID::kMaxReplicas) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid erasure coding shard counts");
        }
    }
    return Status::OK();
}

} // namespace pain::common
