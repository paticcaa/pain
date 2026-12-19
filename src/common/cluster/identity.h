#pragma once

#include <pain/status.h>
#include "pain/proto/asura.pb.h"

namespace pain::cluster {

inline constexpr size_t kTokenBytes = 32;

Status validate(const proto::asura::Identity& identity);
Status load_identity(const std::string& path, proto::asura::Identity* identity);
Status provision(const std::string& path,
                 const std::string& cluster_id,
                 proto::asura::Role role,
                 const std::string& endpoint,
                 proto::asura::Identity* identity);

} // namespace pain::cluster
