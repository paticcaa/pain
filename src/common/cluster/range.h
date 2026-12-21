#pragma once

#include <pain/status.h>
#include <algorithm>
#include <string_view>
#include "pain/proto/yama.pb.h"

namespace pain::common {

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

inline const proto::Partition* locate_partition(const proto::yama::Pool& pool, std::string_view path) {
    const auto& partitions = pool.partitions();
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
