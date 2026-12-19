#include "sad/common.h"

#include <fmt/format.h>
#include <nlohmann/json.hpp>

#include <pain/base/plog.h>
#include <pain/base/tracer.h>

using Json = nlohmann::ordered_json;

namespace pain::sad {

Json pb_to_json(const google::protobuf::Message& message) {
    json2pb::Pb2JsonOptions options;
    options.enable_protobuf_map = true;
    options.enum_option = json2pb::OUTPUT_ENUM_BY_NAME;
    options.jsonify_empty_array = true;
    options.pretty_json = true;
    options.always_print_primitive_fields = true;
    std::string out;
    json2pb::ProtoMessageToJson(message, &out, options);
    auto j = Json::parse(out);
    return j;
}

void print(const Status& status) {
    Json out;
    out["header"] = {
        {"status", status.error_code()},
        {"message", status.error_str()},
        {"trace_id", get_current_trace_id()},
    };
    fmt::print("{}\n", out.dump(2));
}

void print(const brpc::Controller& cntl, const google::protobuf::Message* message, std::function<void(Json&)> f) {
    Json out;
    out["header"] = {
        {"status", cntl.ErrorCode()},
        {"message", cntl.ErrorText()},
        {"trace_id", get_current_trace_id()},
        {"remote_side", butil::endpoint2str(cntl.remote_side()).c_str()},
    };

    if (message != nullptr) {
        auto j = pb_to_json(*message);
        out.merge_patch(j);
    }

    try {
        if (f) {
            f(out);
        }
    } catch (const std::exception& e) {
        PLOG_ERROR(("desc", "failed to call user function")("error", e.what()));
    }

    fmt::print("{}\n", out.dump(2));
}

std::string format_command(const std::string& name) {
    std::string normalized_name;
    for (auto c : name) {
        if (c == '_') {
            c = '-';
        }
        normalized_name += c;
    }
    return normalized_name;
}

} // namespace pain::sad
