#include "asura/sdk/rpc_client.h"

#include <brpc/channel.h>

namespace pain::asura {

butil::Status init_channel(const char* group, const braft::PeerId& leader, ::brpc::Channel* channel) {
    if (channel == nullptr) {
        return butil::Status(PAIN_ERR_INVALID_ARGUMENT, "Channel is nullptr");
    }
    SPAN("asura", init_channel_span, "init-channel");
    ::brpc::ChannelOptions opts;
    opts.timeout_ms = kDefaultTimeoutMs;
    opts.max_retry = 0;
    opts.connect_timeout_ms = kDefaultConnectTimeoutMs;

    if (channel->Init(leader.addr, &opts) != 0) {
        PLOG_ERROR(("desc", "Fail to init channel to")("leader", leader.to_string()));
        braft::rtb::update_leader(group, braft::PeerId());
        init_channel_span->SetStatus(opentelemetry::trace::StatusCode::kError, "init channel error");
        init_channel_span->End();
        return butil::Status(ECONNREFUSED, "Fail to init channel to " + leader.to_string());
    }

    init_channel_span->SetStatus(opentelemetry::trace::StatusCode::kOk);
    init_channel_span->End();
    return butil::Status::OK();
}

} // namespace pain::asura
