#pragma once

#include <pain/base/file_id.h>
#include <algorithm>
#include <string_view>
#include "pain/proto/common.pb.h"

namespace pain::common {

struct PartitionKey {
    uint32_t cluster_id;
    uint32_t pool_id;
    uint32_t partition_id;

    auto operator<=>(const PartitionKey&) const = default;
    bool valid() const {
        return cluster_id != 0 && pool_id != 0 && partition_id != 0 && partition_id <= FileID::kMaxPartition;
    }
    std::string group() const {
        return std::to_string(cluster_id) + "-" + std::to_string(pool_id) + "-" + std::to_string(partition_id);
    }
};

inline PartitionKey partition_key(const proto::Partition& part) {
    return {part.cluster_id(), part.pool_id(), part.id()};
}

// The same byte sequence must be used for routing and for storage. Collapse
// redundant slashes before routing and reject ambiguous traversal components.
inline Status normalize_path(std::string_view path, std::string* result) {
    if (!path.starts_with('/') || path.contains('\0')) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Expected an absolute path");
    }
    result->clear();
    while (!path.empty()) {
        path.remove_prefix(1);
        auto component = path.substr(0, path.find('/'));
        if (component == "." || component == "..") {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Path cannot contain . or .. components");
        }
        if (!component.empty()) {
            result->push_back('/');
            result->append(component);
        }
        path.remove_prefix(component.size());
    }
    if (result->empty()) {
        *result = "/";
    }
    return Status::OK();
}

// An interior boundary may retain one trailing slash to split on a path prefix.
inline bool valid_split_key(std::string_view key) {
    std::string normalized;
    return normalize_path(key, &normalized).ok() && normalized != "/" && (key == normalized || key == normalized + "/");
}

inline bool valid_partition_range(const proto::Partition& partition) {
    const auto& start = partition.start_key();
    const auto& end = partition.end_key();
    return (start.empty() || valid_split_key(start)) && (end.empty() || (start < end && valid_split_key(end)));
}

inline bool partition_contains(const proto::Partition& partition, std::string_view path) {
    return path >= partition.start_key() && (partition.end_key().empty() || path < partition.end_key());
}

inline const proto::Partition* locate_partition(const google::protobuf::RepeatedPtrField<proto::Partition>& partitions,
                                                std::string_view path) {
    auto it = std::upper_bound(partitions.begin(), partitions.end(), path, [](auto key, const auto& part) {
        return key < part.start_key();
    });
    if (it == partitions.begin()) {
        return nullptr;
    }
    --it;
    return partition_contains(*it, path) ? &*it : nullptr;
}

} // namespace pain::common
