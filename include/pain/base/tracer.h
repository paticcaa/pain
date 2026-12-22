#pragma once

#include <brpc/controller.h>
#include <gflags/gflags.h>
#include <opentelemetry/trace/provider.h>
#include <opentelemetry/trace/tracer.h>
#include <memory>
#include <string>

DECLARE_string(pain_base_tracer_otlp_http_exporter_url);
DECLARE_bool(pain_base_tracer_otlp_http_exporter_enable);
DECLARE_bool(pain_base_tracer_otlp_file_exporter_enable);
DECLARE_string(pain_base_tracer_otlp_file_exporter_path);

namespace pain {

using Tracer = opentelemetry::trace::Tracer;

/// Install Pain's process-wide OpenTelemetry provider and bthread context storage.
/// Call once before starting workers or creating spans. Applications that already
/// manage OpenTelemetry should skip both init_tracer() and cleanup_tracer().
/// @param service_name Service name included in exported spans.
void init_tracer(const std::string& service_name);

/// Stop exporting after all worker threads, spans and scopes have finished.
void cleanup_tracer();

inline std::shared_ptr<opentelemetry::trace::Tracer> get_tracer(const std::string& tracer_name) {
    auto provider = opentelemetry::trace::Provider::GetTracerProvider();
    return provider->GetTracer(tracer_name);
}

inline std::string get_trace_id(const std::shared_ptr<opentelemetry::trace::Span>& span) {
    constexpr int kTraceIdLength = 32;
    opentelemetry::trace::SpanContext span_context = span->GetContext();
    char trace_id_buf[kTraceIdLength] = {};
    span_context.trace_id().ToLowerBase16(trace_id_buf);
    std::string trace_id = std::string(trace_id_buf, kTraceIdLength);
    return trace_id;
}

inline std::string get_current_trace_id() {
    return get_trace_id(opentelemetry::trace::Tracer::GetCurrentSpan());
}

void inject_tracer(brpc::Controller* cntl);
opentelemetry::context::Context extract_context(brpc::Controller* cntl);
} // namespace pain
