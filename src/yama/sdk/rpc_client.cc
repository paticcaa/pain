#include "yama/sdk/rpc_client.h"
#include <algorithm>

namespace pain::yama {

Status connect(brpc::Channel* channel, const std::string& address, int timeout_ms) {
    constexpr int max_connect_timeout_ms = 2000;
    brpc::ChannelOptions options;
    options.timeout_ms = timeout_ms;
    options.connect_timeout_ms = std::min(max_connect_timeout_ms, timeout_ms);
    options.max_retry = 0;
    const bool discovery = address.contains("://");
    if (address.empty() ||
        (discovery ? channel->Init(address.c_str(), "rr", &options) : channel->Init(address.c_str(), &options)) != 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid RootServer address or naming URI");
    }
    return Status::OK();
}

} // namespace pain::yama
