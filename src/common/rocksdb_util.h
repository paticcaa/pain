#pragma once

#include <pain/status.h>
#include <rocksdb/status.h>

namespace pain::common {

inline Status convert_to_pain_status(const rocksdb::Status& status) {
    if (status.ok()) {
        return Status::OK();
    }
    auto code = PAIN_ERR_IO_ERROR;
    if (status.IsNotFound()) {
        code = PAIN_ERR_NOT_FOUND;
    } else if (status.IsNoSpace() || status.IsMemoryLimit()) {
        code = PAIN_ERR_RESOURCE_EXHAUSTED;
    } else if (status.IsInvalidArgument()) {
        code = PAIN_ERR_INVALID_ARGUMENT;
    } else if (status.IsNotSupported()) {
        code = PAIN_ERR_UNIMPLEMENTED;
    } else if (status.IsTimedOut()) {
        code = PAIN_ERR_TIMEOUT;
    } else if (status.IsBusy() || status.IsTryAgain() || status.IsMergeInProgress() || status.IsShutdownInProgress()) {
        code = PAIN_ERR_UNAVAILABLE;
    }
    return Status(code, status.ToString());
}

} // namespace pain::common
