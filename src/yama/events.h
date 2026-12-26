#pragma once

#include <pain/proto/yama.pb.h>
#include <chrono>
#include <cstdint>
#include <functional>
#include <string>

namespace pain::yama {

struct MemberEvent {
    proto::yama::Role role;
    uint32_t node_id;
    std::string endpoint;
    bool online;
    std::chrono::system_clock::time_point detected_at = std::chrono::system_clock::now();
};

using MemberEventSink = std::function<void(const MemberEvent&)>;

MemberEventSink make_member_event_sink();

} // namespace pain::yama
