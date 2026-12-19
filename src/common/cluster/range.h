#pragma once

#include <pain/status.h>
#include <algorithm>
#include <string_view>
#include "pain/proto/asura.pb.h"

namespace pain::cluster {

// The same byte sequence must be used for routing and for storage. Collapse
// redundant slashes before routing and reject ambiguous traversal components.
inline Status normalize(std::string_view path, std::string* result) {
    if (!path.starts_with('/') || path.contains('\0')) {
        return Status(EINVAL, "Expected an absolute path");
    }
    result->clear();
    while (!path.empty()) {
        path.remove_prefix(1);
        auto component = path.substr(0, path.find('/'));
        if (component == "." || component == "..") {
            return Status(EINVAL, "Path cannot contain . or .. components");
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

inline bool contains(const proto::Partition& partition, std::string_view path) {
    return path >= partition.start_key() && (partition.end_key().empty() || path < partition.end_key());
}

inline const proto::Partition* locate(const proto::asura::Pool& pool, std::string_view path) {
    const auto& partitions = pool.partitions();
    auto it = std::upper_bound(partitions.begin(), partitions.end(), path, [](auto key, const auto& part) {
        return key < part.start_key();
    });
    if (it == partitions.begin()) {
        return nullptr;
    }
    --it;
    return contains(*it, path) ? &*it : nullptr;
}

} // namespace pain::cluster
