#pragma once

#include <brpc/server.h>
#include <chrono>
#include <thread>
#include "common/rsm/rsm.h"
#include "yama/events.h"

namespace pain::yama {

// One process hosts one catalog group on the same port as the business RPCs.
class YamaServer {
public:
    static constexpr int kDefaultHeartbeatIntervalMs = 1000;
    static constexpr int kDefaultHeartbeatTimeoutMs = 5000;

    struct Options {
        uint32_t cluster_id = 0;
        std::string listen_address;
        std::string peers;
        std::string data_path;
        bool create_if_missing = false;
        int idle_timeout_s = -1;
        std::chrono::milliseconds heartbeat_interval{kDefaultHeartbeatIntervalMs};
        std::chrono::milliseconds heartbeat_timeout{kDefaultHeartbeatTimeoutMs};
    };

    ~YamaServer();
    Status start(const Options& options, MemberEventSink emit = {});
    void run() {
        _server.RunUntilAskedToQuit();
    }

private:
    common::RsmPtr _rsm;
    brpc::Server _server;
    std::jthread _monitor;
};

} // namespace pain::yama
