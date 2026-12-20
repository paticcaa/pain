#pragma once

#include <brpc/server.h>
#include <pain/status.h>

namespace pain::common {

// gflags validator used at startup and by brpc's live flag service.
bool set_log_level(const char* flag, const std::string& value);

// Construct before any stores, RPC services or workers. They may log through
// the current tracing context even while they are being destroyed.
class ServerRuntime {
public:
    ServerRuntime(const std::string& name, const std::string& log_level);
    ~ServerRuntime();
    ServerRuntime(const ServerRuntime&) = delete;
    ServerRuntime& operator=(const ServerRuntime&) = delete;
};

Status start_server(brpc::Server& server,
                    const std::string& address,
                    int idle_timeout_s,
                    brpc::HealthReporter* health = nullptr);

} // namespace pain::common
