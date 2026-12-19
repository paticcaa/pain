#pragma once

#include <asm-generic/errno.h>
#include <braft/raft.h>
#include <braft/route_table.h>
#include <braft/util.h>
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <butil/endpoint.h>
#include <boost/assert.hpp>

#include <string>
#include <type_traits>

#include <pain/base/brpc_text_map_carrier.h>
#include <pain/base/future.h>
#include <pain/base/macro.h>
#include <pain/base/plog.h>
#include <pain/base/tracer.h>

namespace pain::asura {

constexpr int DEFAULT_TIMEOUT_MS = 20000;
constexpr int DEFAULT_CONNECT_TIMEOUT_MS = 2000;

template <typename T>
struct MemberWrapper {};

template <typename Ret, typename T>
struct MemberWrapper<Ret T::*> {
    using ClassType = T;
};

butil::Status init_channel(const char* group, const braft::PeerId& leader, ::brpc::Channel* channel);

template <typename CallFunc, typename Request, typename Response>
    requires std::is_member_function_pointer_v<CallFunc>
butil::Status call_rpc(const char* group,
                       const CallFunc& call_func,
                       const Request* request,
                       Response* response,
                       int timeout_ms = DEFAULT_TIMEOUT_MS,
                       int connect_timeout_ms = DEFAULT_CONNECT_TIMEOUT_MS) {
    BOOST_ASSERT(response != nullptr);
    PLOG_DEBUG(("desc", "rpc request")("request", request->DebugString()));

    SPAN("asura", span);

    // A redirect is safe to retry. Never replay an ambiguous transport failure.
    constexpr int kAttempts = 3;
    for (int attempt = 0; attempt < kAttempts; ++attempt) {
        braft::PeerId leader;
        if (braft::rtb::select_leader(group, &leader) != 0) {
            auto status = braft::rtb::refresh_leader(group, connect_timeout_ms);
            if (!status.ok()) {
                return status;
            }
            if (braft::rtb::select_leader(group, &leader) != 0) {
                return butil::Status(EAGAIN, "No leader for %s", group);
            }
        }

        ::brpc::Channel channel;
        auto status = init_channel(group, leader, &channel);
        if (!status.ok()) {
            PLOG_ERROR(("desc", "init channel failed")("error", status.error_str()));
            return status;
        }

        typename MemberWrapper<CallFunc>::ClassType::Stub stub(&channel);

        ::brpc::Controller cntl;
        cntl.set_timeout_ms(timeout_ms);

        opentelemetry::trace::StartSpanOptions options;
        options.kind = opentelemetry::trace::SpanKind::kClient;
        SPAN("asura", span, "pain-rpc-call")

        auto current_ctx = opentelemetry::context::RuntimeContext::GetCurrent();
        BrpcTextMapCarrier carrier(&cntl);
        auto prop = opentelemetry::context::propagation::GlobalTextMapPropagator::GetGlobalPropagator();
        prop->Inject(carrier, current_ctx);
        // sync call
        std::invoke(call_func, &stub, &cntl, request, response, nullptr);

        if (cntl.Failed()) {
            response->Clear();
            PLOG_ERROR(("desc", "call rpc failed")("error", cntl.ErrorText()));
            braft::rtb::update_leader(group, braft::PeerId());
            span->SetStatus(opentelemetry::trace::StatusCode::kError, cntl.ErrorText());
            span->End();
            return butil::Status(cntl.ErrorCode(), cntl.ErrorText());
        }

        const auto& header = response->header();
        if (header.status() != EREMCHG) {
            return butil::Status(header.status(), header.message());
        }
        braft::rtb::update_leader(group, braft::PeerId());
        response->Clear();
    }
    return butil::Status(EAGAIN, "Leader unstable for %s", group);
}

} // namespace pain::asura
