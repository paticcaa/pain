#pragma once

#include <bthread/mutex.h>
#include "pain/proto/oni.pb.h"
#include "common/disk.h"

namespace pain::oni {

// Stand-in for local device management. Only record explicitly added
// numbers. No disk is opened or formatted and no capacity is advertised.
class MemoryDisks {
public:
    MemoryDisks(uint32_t cluster_id, uint32_t oni_id) : _cluster_id(cluster_id), _oni_id(oni_id) {}

    Status add(uint32_t cluster_id, uint32_t oni_id, const common::DiskList& batch, common::DiskList* result) {
        if (cluster_id != _cluster_id || oni_id != _oni_id) {
            return Status(PAIN_ERR_STALE, "AddDisk targets another cluster or Oni instance");
        }
        std::lock_guard lock(_mutex);
        auto status = common::merge_disks(batch, &_disks);
        if (status.ok()) {
            *result = _disks;
        }
        return status;
    }

    void report(proto::oni::HeartbeatResponse* result) const {
        result->set_cluster_id(_cluster_id);
        result->set_oni_id(_oni_id);
        std::lock_guard lock(_mutex);
        *result->mutable_disks() = _disks;
    }

private:
    const uint32_t _cluster_id;
    const uint32_t _oni_id;
    mutable bthread::Mutex _mutex;
    common::DiskList _disks;
};
} // namespace pain::oni
