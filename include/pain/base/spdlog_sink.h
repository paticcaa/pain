#pragma once

#include <glog/logging.h>
#include <string_view>
#include <spdlog/spdlog.h>

namespace pain {

class SpdlogSink final : public google::LogSink {
public:
    SpdlogSink() {
        if (_owns_logging) {
            google::InitGoogleLogging("pain");
            // The rotating spdlog sink owns the log files.
            for (int level = 0; level < google::NUM_SEVERITIES; ++level) {
                google::SetLogDestination(static_cast<google::LogSeverity>(level), "");
            }
        }
        google::AddLogSink(this);
    }

    ~SpdlogSink() override {
        google::RemoveLogSink(this);
        if (_owns_logging) {
            google::ShutdownGoogleLogging();
        }
    }

    void send(google::LogSeverity severity,
              const char* file,
              const char*,
              int line,
              const google::LogMessageTime&,
              const char* message,
              size_t size) override {
        static constexpr spdlog::level::level_enum kLevels[] = {
            spdlog::level::debug, spdlog::level::warn, spdlog::level::err, spdlog::level::critical};
        write(kLevels[severity], file, line, {message, size});
    }

private:
    const bool _owns_logging = !google::IsGoogleLoggingInitialized();

    SpdlogSink(const SpdlogSink&) = delete;
    SpdlogSink& operator=(const SpdlogSink&) = delete;

    static void write(spdlog::level::level_enum level, const char* file, int line, std::string_view message) {
        auto* logger = spdlog::default_logger_raw();
        logger->log(spdlog::source_loc{file, line, ""}, level, "{}", message);
        if (level == spdlog::level::critical) {
            logger->flush();
        }
    }
};

} // namespace pain
