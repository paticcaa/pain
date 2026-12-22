#pragma once

#include <pain/proto/common.pb.h>
#include <pain/status.h>
#include <set>

namespace pain::common {
using DiskList = google::protobuf::RepeatedPtrField<proto::Disk>;

class DiskHost {
public:
    virtual ~DiskHost() = default;
    virtual Status add(uint32_t cluster_id, uint32_t oni_id, const DiskList& batch, DiskList* result) = 0;
    virtual void report(DiskList* result) const = 0;
};

inline bool valid_disk(const proto::Disk& disk) {
    return disk.has_index() && disk.index() <= UINT16_MAX;
}

// Validate the whole batch before publishing the sorted union.
inline Status merge_disks(const DiskList& batch, DiskList* disks) {
    if (batch.empty()) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Missing disk numbers");
    }
    std::set<uint16_t> indexes;
    for (const auto& disk : *disks) {
        indexes.insert(disk.index());
    }
    for (const auto& disk : batch) {
        if (!valid_disk(disk)) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Expected disk numbers in [0, 65535]");
        }
        indexes.insert(disk.index());
    }
    disks->Clear();
    for (auto index : indexes) {
        disks->Add()->set_index(index);
    }
    return Status::OK();
}
} // namespace pain::common
