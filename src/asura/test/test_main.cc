#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <pain/base/plog.h>
#include <pain/base/spdlog_sink.h>

DEFINE_string(pain_asura_test_log_level, "debug", "Log level");
DECLARE_int32(pain_asura_raft_snapshot_interval_s);

int main(int argc, char** argv) {
    testing::InitGoogleTest(&argc, argv);
    // Tests request snapshots explicitly. braft randomizes the first periodic
    // save, which can race the request and return EBUSY.
    FLAGS_pain_asura_raft_snapshot_interval_s = 0;
    gflags::ParseCommandLineFlags(&argc, &argv, false);

    pain::LoggerOptions logger_options = {
        .file_name = "test_asura.log",
        .name = "asura",
        .level_log = spdlog::level::from_str(FLAGS_pain_asura_test_log_level),
        .async_threads = 1,
    };

    static auto s_flush_log = pain::make_logger(logger_options);
    static pain::SpdlogSink s_spdlog_sink;

    pain::init_tracer("test_asura");
    auto stop_tracer = pain::make_scope_exit([]() {
        pain::cleanup_tracer();
    });

    auto ret = RUN_ALL_TESTS();
    PLOG_INFO(("desc", "test finished")("ret", ret));
    return ret;
}
