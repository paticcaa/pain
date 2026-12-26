#include "yama/events.h"

#include <opentelemetry/exporters/otlp/otlp_http_log_record_exporter_factory.h>
#include <opentelemetry/exporters/otlp/otlp_http_log_record_exporter_options.h>
#include <opentelemetry/sdk/logs/batch_log_record_processor_factory.h>
#include <opentelemetry/sdk/logs/logger_provider.h>
#include <pain/base/plog.h>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <memory>
#include <string_view>
#include <utility>

namespace pain::yama {
namespace {
using namespace std::chrono_literals;
namespace sdk = opentelemetry::sdk::logs;
namespace otlp = opentelemetry::exporter::otlp;

bool local_endpoint(std::string_view url) {
    constexpr std::string_view kPrefix = "http://127.0.0.1:";
    constexpr std::string_view kSuffix = "/v1/logs";
    if (!url.starts_with(kPrefix) || !url.ends_with(kSuffix)) {
        return false;
    }
    url.remove_prefix(kPrefix.size());
    url.remove_suffix(kSuffix.size());
    uint16_t port = 0;
    const auto [end, error] = std::from_chars(url.begin(), url.end(), port);
    return error == std::errc{} && end == url.end() && port != 0;
}

std::shared_ptr<sdk::LoggerProvider> local_provider() {
    // Only the node daemon configures this endpoint. A standalone Yama must
    // never fall back to the SDK's default collector or the trace endpoint.
    const auto* url = std::getenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT");
    if (url == nullptr || !local_endpoint(url)) {
        return nullptr;
    }
    otlp::OtlpHttpLogRecordExporterOptions options;
    options.url = url;
    options.content_type = otlp::HttpRequestContentType::kBinary;
    options.timeout = 500ms;
    options.retry_policy_max_attempts = 1;
    options.compression.clear();
    options.http_headers.clear();
    auto exporter = otlp::OtlpHttpLogRecordExporterFactory::Create(options);
    constexpr size_t kQueueSize = 1024;
    constexpr size_t kBatchSize = 128;
    sdk::BatchLogRecordProcessorOptions batch;
    batch.max_queue_size = kQueueSize;
    batch.max_export_batch_size = kBatchSize;
    batch.schedule_delay_millis = 250ms;
    auto processor = sdk::BatchLogRecordProcessorFactory::Create(std::move(exporter), batch);
    auto resource = opentelemetry::sdk::resource::Resource::Create({});
    return std::make_shared<sdk::LoggerProvider>(std::move(processor), resource);
}

} // namespace

MemberEventSink make_member_event_sink() {
    return [provider = local_provider()](const MemberEvent& event) {
        const auto* name = event.online ? "pain.member.online" : "pain.member.offline";
        const auto* role = event.role == proto::yama::ROLE_ONI ? "oni" : "asura";
        if (event.online) {
            PLOG_INFO(("event", name)("role", role)("node_id", event.node_id)("endpoint", event.endpoint));
        } else {
            PLOG_WARN(("event", name)("role", role)("node_id", event.node_id)("endpoint", event.endpoint));
        }
        if (!provider) {
            return;
        }
        auto logger = provider->GetLogger("pain.events", "pain.cluster");
        auto record = logger->CreateLogRecord();
        if (!record) {
            return;
        }
        record->SetTimestamp(event.detected_at);
        record->SetEventId(0, name);
        record->SetSeverity(event.online ? opentelemetry::logs::Severity::kInfo : opentelemetry::logs::Severity::kWarn);
        record->SetAttribute("role", role);
        record->SetAttribute("node_id", static_cast<int64_t>(event.node_id));
        record->SetAttribute("endpoint", event.endpoint);
        logger->EmitLogRecord(std::move(record), opentelemetry::trace::Tracer::GetCurrentSpan()->GetContext());
    };
}

} // namespace pain::yama
