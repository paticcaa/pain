#pragma once

#include <brpc/controller.h>
#include <pain/status.h>

namespace pain::common {

inline bool is_pain_error(int code) {
    // Include codes introduced by newer services.
    constexpr int kFirst = 20000;
    constexpr int kLast = 29999;
    return code >= kFirst && code <= kLast;
}

inline void set_rpc_status(brpc::Controller* controller, const Status& status) {
    if (!status.ok()) {
        controller->SetFailed(status.error_code(), "%s", status.error_cstr());
    }
}

inline Status rpc_status(const brpc::Controller& controller) {
    return controller.Failed() ? Status(controller.ErrorCode(), controller.ErrorText()) : Status::OK();
}

} // namespace pain::common
