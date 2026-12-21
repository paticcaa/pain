#pragma once

#include <pain/status.h>

namespace pain::common {

// A deterministic rejection (e.g. an existing path) consumes a log entry.
// A local failure must stop this replica before its sequence can diverge.
struct ApplyResult {
    Status status;
    bool fatal = false;

    static ApplyResult storage(const Status& status) {
        return {status, !status.ok()};
    }
};

} // namespace pain::common
