#include <opentelemetry/context/propagation/global_propagator.h>
#include <opentelemetry/exporters/ostream/span_exporter_factory.h>
#include <opentelemetry/exporters/otlp/otlp_http_exporter_factory.h>
#include <opentelemetry/exporters/otlp/otlp_http_exporter_options.h>
#include <opentelemetry/sdk/common/global_log_handler.h>
#include <opentelemetry/sdk/trace/simple_processor_factory.h>
#include <opentelemetry/sdk/trace/tracer_context.h>
#include <opentelemetry/sdk/trace/tracer_context_factory.h>
#include <opentelemetry/sdk/trace/tracer_provider_factory.h>
#include <opentelemetry/trace/propagation/http_trace_context.h>
#include <pain/base/brpc_text_map_carrier.h>
#include <pain/base/bthread_local_context_storage.h>
#include <pain/base/tracer.h>
#include <fstream>
#include <spdlog/spdlog.h>

DEFINE_string(pain_base_tracer_otlp_http_exporter_url, "http://localhost:4318/v1/traces", "OTLP exporter URL");
DEFINE_bool(pain_base_tracer_otlp_http_exporter_enable, true, "Enable OTLP HTTP exporter");
DEFINE_bool(pain_base_tracer_otlp_file_exporter_enable, false, "Enable OTLP file exporter");
DEFINE_string(pain_base_tracer_otlp_file_exporter_path, "trace_exporter", "OTLP file exporter path");
namespace otlp = opentelemetry::exporter::otlp;

namespace pain {
namespace {

namespace otel_log = opentelemetry::sdk::common::internal_log;

// OStreamSpanExporter borrows the stream for the lifetime of the provider.
std::ofstream g_trace_file;

class TraceLogHandler final : public otel_log::LogHandler {
    void Handle(otel_log::LogLevel level,
                const char* file,
                int line,
                const char* msg,
                const opentelemetry::sdk::common::AttributeMap&) noexcept override {
        static constexpr spdlog::level::level_enum kLevels[] = {
            spdlog::level::debug, spdlog::level::err, spdlog::level::warn, spdlog::level::debug, spdlog::level::trace};
        spdlog::default_logger_raw()->log(
            spdlog::source_loc{file, line, ""}, kLevels[static_cast<int>(level)], "{}", msg);
    }
};

} // namespace

void init_tracer(const std::string& service_name) {
    otel_log::GlobalLogHandler::SetLogHandler(std::make_shared<TraceLogHandler>());
    otel_log::GlobalLogHandler::SetLogLevel(otel_log::LogLevel::Debug);
    opentelemetry::context::RuntimeContext::SetRuntimeContextStorage(std::make_shared<BthreadLocalContextStorage>());

    std::vector<std::unique_ptr<opentelemetry::sdk::trace::SpanProcessor>> processors;
    if (FLAGS_pain_base_tracer_otlp_http_exporter_enable) {
        otlp::OtlpHttpExporterOptions opts;
        opts.url = FLAGS_pain_base_tracer_otlp_http_exporter_url;
        auto exporter = otlp::OtlpHttpExporterFactory::Create(opts);

        auto processor = opentelemetry::sdk::trace::SimpleSpanProcessorFactory::Create(std::move(exporter));
        processors.push_back(std::move(processor));
    }

    if (FLAGS_pain_base_tracer_otlp_file_exporter_enable) {
        std::string filename = FLAGS_pain_base_tracer_otlp_file_exporter_path + "." + service_name + ".otlp";
        g_trace_file.open(filename, std::ios::binary | std::ios::app);
        auto exporter = opentelemetry::exporter::trace::OStreamSpanExporterFactory::Create(g_trace_file);
        auto processor = opentelemetry::sdk::trace::SimpleSpanProcessorFactory::Create(std::move(exporter));
        processors.push_back(std::move(processor));
    }

    auto resource = opentelemetry::sdk::resource::Resource::Create({{"service.name", service_name}});
    // Default is an always-on sampler.
    std::unique_ptr<opentelemetry::sdk::trace::TracerContext> context =
        opentelemetry::sdk::trace::TracerContextFactory::Create(std::move(processors), resource);

    std::shared_ptr<opentelemetry::trace::TracerProvider> provider =
        opentelemetry::sdk::trace::TracerProviderFactory::Create(std::move(context));
    opentelemetry::trace::Provider::SetTracerProvider(provider);
    opentelemetry::context::propagation::GlobalTextMapPropagator::SetGlobalPropagator(
        std::make_shared<opentelemetry::trace::propagation::HttpTraceContext>());
}

void cleanup_tracer() {
    opentelemetry::trace::Provider::SetTracerProvider(nullptr);
    if (g_trace_file.is_open()) {
        g_trace_file.close();
    }
    opentelemetry::context::propagation::GlobalTextMapPropagator::SetGlobalPropagator(nullptr);
    // RuntimeContext dereferences its storage even when tracing is disabled.
    opentelemetry::context::RuntimeContext::SetRuntimeContextStorage(
        std::make_shared<opentelemetry::context::ThreadLocalContextStorage>());
}

void inject_tracer(brpc::Controller* cntl) {
    auto current_ctx = opentelemetry::context::RuntimeContext::GetCurrent();
    BrpcTextMapCarrier carrier(cntl);
    auto prop = opentelemetry::context::propagation::GlobalTextMapPropagator::GetGlobalPropagator();
    prop->Inject(carrier, current_ctx);
}

opentelemetry::context::Context extract_context(brpc::Controller* cntl) {
    BrpcTextMapCarrier carrier(cntl);
    auto prop = opentelemetry::context::propagation::GlobalTextMapPropagator::GetGlobalPropagator();
    auto current_ctx = opentelemetry::context::RuntimeContext::GetCurrent();
    auto new_context = prop->Extract(carrier, current_ctx);
    return new_context;
}

} // namespace pain
