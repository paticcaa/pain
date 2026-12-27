#include "yama/sdk/rpc_client.h"
#include <brpc/retry_policy.h>
#include <algorithm>
#include <cerrno>

namespace pain::yama {
namespace {

// Only retry failures known to precede dispatch, including for mutating RPCs.
class LeaderRetryPolicy final : public brpc::RetryPolicy {
public:
    bool DoRetry(const brpc::Controller* controller) const override {
        const int code = controller->ErrorCode();
        return code == PAIN_ERR_NOT_LEADER || code == brpc::ELOGOFF || code == ECONNREFUSED || code == EHOSTDOWN ||
               code == EHOSTUNREACH || code == ENETUNREACH;
    }
};

} // namespace

Status connect(brpc::Channel* channel, const std::string& address, int timeout_ms) {
    constexpr int kMaxConnectTimeoutMs = 2000;
    brpc::ChannelOptions options;
    options.timeout_ms = timeout_ms;
    options.connect_timeout_ms = std::min(kMaxConnectTimeoutMs, timeout_ms);
    const bool discovery = address.contains("://");
    static const LeaderRetryPolicy kLeaderRetryPolicy;
    constexpr int kMaxReplicas = 5;
    options.retry_policy = &kLeaderRetryPolicy;
    options.max_retry = discovery ? kMaxReplicas - 1 : 0;
    if (address.empty() ||
        (discovery ? channel->Init(address.c_str(), "rr", &options) : channel->Init(address.c_str(), &options)) != 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid Yama address or naming URI");
    }
    return Status::OK();
}

} // namespace pain::yama
