#include "common/cluster/identity.h"

#include <butil/endpoint.h>
#include <pain/base/scope_exit.h>
#include <pain/base/uuid.h>
#include <unistd.h>
#include <fstream>

namespace pain::cluster {

Status validate(const proto::asura::Identity& identity) {
    const auto& node = identity.node();
    if (!UUID::valid(identity.cluster_id()) || !UUID::valid(node.id()) || identity.token().size() != kTokenBytes) {
        return Status(EINVAL, "Invalid cluster or node identity");
    }
    if (node.role() != proto::asura::MS && node.role() != proto::asura::CS) {
        return Status(EINVAL, "Expected an MS or CS");
    }
    butil::EndPoint endpoint;
    if (butil::str2endpoint(node.endpoint().c_str(), &endpoint) != 0 || endpoint.port <= 0 ||
        endpoint.ip == butil::IP_ANY || node.endpoint() != butil::endpoint2str(endpoint).c_str()) {
        return Status(EINVAL, "Invalid node endpoint");
    }
    return Status::OK();
}

Status load_identity(const std::string& path, proto::asura::Identity* identity) {
    std::ifstream input(path, std::ios::binary);
    if (!input) {
        return Status(errno, "Cannot open node identity file %s", path.c_str());
    }
    if (!identity->ParseFromIstream(&input)) {
        return Status(EINVAL, "Invalid node identity file");
    }
    return validate(*identity);
}

Status provision(const std::string& path,
                 const std::string& cluster_id,
                 proto::asura::Role role,
                 const std::string& endpoint,
                 proto::asura::Identity* identity) {
    // Publish the credential before the RPC. A lost response can then be retried with the same identity.
    auto status = load_identity(path, identity);
    if (status.ok()) {
        if (identity->cluster_id() != cluster_id || identity->node().role() != role ||
            identity->node().endpoint() != endpoint) {
            return Status(EEXIST, "Existing identity belongs to a different cluster, role or endpoint");
        }
        return status;
    }
    if (status.error_code() != ENOENT) {
        return status;
    }
    identity->set_cluster_id(cluster_id);
    identity->mutable_node()->set_role(role);
    identity->mutable_node()->set_endpoint(endpoint);
    identity->mutable_node()->set_id(UUID::generate().str());
    auto* token = identity->mutable_token();
    token->resize(kTokenBytes);
    if (getentropy(token->data(), token->size()) != 0) {
        return Status(errno, "Cannot generate node credential");
    }
    status = validate(*identity);
    if (!status.ok()) {
        return status;
    }
    auto tmp = path + ".XXXXXX";
    int fd = mkstemp(tmp.data());
    if (fd < 0) {
        return Status(errno, "Cannot create node identity file");
    }
    SCOPE_EXIT {
        close(fd);
        unlink(tmp.c_str());
    };
    if (!identity->SerializeToFileDescriptor(fd) || fsync(fd) != 0) {
        return Status(EIO, "Cannot save node identity");
    }
    if (link(tmp.c_str(), path.c_str()) != 0) {
        return Status(errno, "Cannot publish node identity");
    }
    return Status::OK();
}

} // namespace pain::cluster
