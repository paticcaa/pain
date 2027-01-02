#pragma once

#include <pain/base/file_id.h>
#include <pain/status.h>
#include <array>
#include "pain/proto/common.pb.h"

namespace pain::asura {

struct PlacementGroup {
    uint32_t id = 0;
    uint64_t epoch = 0;
    std::array<proto::Location, 3> members;
};

// The leader asks the policy for a writable group before proposing a log entry.
class PlacementPolicy {
public:
    virtual ~PlacementPolicy() = default;

    // Adjacent chunks may use the same PG. Return UNAVAILABLE if none is writable.
    virtual Status select_pg(const FileID& file, PlacementGroup* pg) = 0;
};

} // namespace pain::asura
