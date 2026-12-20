#include <gtest/gtest.h>
#include <pain/base/scope_exit.h>
#include <pain/base/spdlog_sink.h>
#include <sstream>
#include <spdlog/sinks/ostream_sink.h>

TEST(SpdlogSink, RoutesBrpcWarningsToTheDefaultLogger) {
    std::ostringstream output;
    auto logger = std::make_shared<spdlog::logger>("test", std::make_shared<spdlog::sinks::ostream_sink_mt>(output));
    logger->set_pattern("%l %v");
    auto previous = spdlog::default_logger();
    auto restore = pain::make_scope_exit([&] {
        spdlog::set_default_logger(previous);
    });
    spdlog::set_default_logger(logger);

    pain::SpdlogSink sink;
    LOG(WARNING) << "brpc log {payload}";
    EXPECT_NE(output.str().find("warning brpc log {payload}"), std::string::npos);
}
