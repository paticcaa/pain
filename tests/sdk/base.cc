#include <pain/base/chunk_id.h>
#include <pain/base/file_id.h>
#include <pain/base/scope_exit.h>
#include <pain/base/tracer.h>
#include <fstream>
#include <iostream>
#include <iterator>
#include <string>

static_assert(pain::kObjectIdVersion == 1);
static_assert(pain::FileID::kSize == 16 && pain::ChunkID::kSize == 24);
static_assert(pain::FileID::kMaxPartition == 0xffff && pain::FileID::kMaxLocalSeq == 0xffffffffff);
static_assert(pain::ChunkID::kMaxPg == 0xffffff && pain::ChunkID::kMaxReplicas == 256);

int main() {
    pain::FileID file;
    pain::ChunkID id;
    pain::ChunkID parsed;
    if (!pain::FileID::make(1, 2, 3, 42, &file).ok() || !pain::ChunkID::make(file, 2, 7, 1, &id).ok() ||
        !pain::ChunkID::from_str(id.str(), &parsed).ok() || parsed != id || parsed.file_id() != file ||
        pain::FileID::from_str_or_die(file.str()) != file || pain::ChunkID::from_str_or_die(id.str()) != id) {
        std::cerr << "Object ID did not round-trip\n";
        return 1;
    }

    FLAGS_pain_base_tracer_otlp_http_exporter_enable = false;
    FLAGS_pain_base_tracer_otlp_file_exporter_enable = true;
    FLAGS_pain_base_tracer_otlp_file_exporter_path = "trace";
    std::string trace_id;
    {
        pain::init_tracer("base_client");
        SCOPE_EXIT {
            pain::cleanup_tracer();
        };
        auto tracer = pain::get_tracer("consumer");
        auto span = tracer->StartSpan("sdk-smoke");
        auto scope = pain::Tracer::WithActiveSpan(span);
        trace_id = pain::get_current_trace_id();
        span->End();
    }
    if (trace_id == std::string(32, '0') || pain::get_current_trace_id() != std::string(32, '0')) {
        std::cerr << "Unexpected trace IDs before and after cleanup: " << trace_id << ' '
                  << pain::get_current_trace_id() << '\n';
        return 2;
    }
    std::ifstream input("trace.base_client.otlp");
    std::string output(std::istreambuf_iterator<char>{input}, {});
    if (!output.contains("sdk-smoke") || !output.contains(trace_id)) {
        std::cerr << "Missing exported span for " << trace_id << " in " << output.size() << " bytes\n";
        return 3;
    }
    return 0;
}
