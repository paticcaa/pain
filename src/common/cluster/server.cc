#include "common/cluster/server.h"

#include <butil/debug/leak_annotations.h>
#include <pain/base/plog.h>
#include <pain/base/spdlog_sink.h>
#include <pain/base/tracer.h>

namespace pain::cluster {

ServerRuntime::ServerRuntime(const std::string& name, const std::string& log_level) {
    static auto s_flush_log = make_logger({
        .file_name = name + ".log",
        .name = name,
        .level_log = spdlog::level::from_str(log_level),
    });
    static SpdlogSink s_sink;
    logging::SetLogSink(&s_sink);
    init_tracer(name);
}

ServerRuntime::~ServerRuntime() {
    cleanup_tracer();
}

Status
start_server(brpc::Server& server, const std::string& address, int idle_timeout_s, brpc::HealthReporter* health) {
    brpc::ServerOptions options;
    options.idle_timeout_sec = idle_timeout_s;
    options.health_reporter = health;
    // brpc's Server::Join deliberately retains its bthread key table pool.
    // Match StartInternal's own LSan annotation when only Pain is ASan-built.
    int result = 0;
    {
        ANNOTATE_SCOPED_MEMORY_LEAK;
        result = server.Start(address.c_str(), &options);
    }
    return result == 0 ? Status::OK() : Status(EIO, "Cannot start RPC server at %s", address.c_str());
}

} // namespace pain::cluster
