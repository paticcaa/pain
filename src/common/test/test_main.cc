#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <pain/base/plog.h>
#include <pain/base/spdlog_sink.h>

DEFINE_string(pain_common_test_log_level, "debug", "Log level");

int main(int argc, char** argv) {
    testing::InitGoogleTest(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, false);

    static pain::SpdlogSink s_spdlog_sink;
    logging::SetLogSink(&s_spdlog_sink);

    pain::LoggerOptions logger_options = {
        .file_name = "test_common.log",
        .name = "asura",
        .level_log = spdlog::level::from_str(FLAGS_pain_common_test_log_level),
        .async_threads = 1,
    };

    static auto s_flush_log = pain::make_logger(logger_options);
    return RUN_ALL_TESTS();
}
