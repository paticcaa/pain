#include <brpc/channel.h>
#include <brpc/controller.h>
#include <fstream>
#include <fmt/format.h>
#include <argparse/argparse.hpp>

#include <pain/base/chunk_id.h>
#include <pain/base/tracer.h>
#include "pain/proto/oni.pb.h"
#include "common/object_id_util.h"
#include "common/rpc_status.h"
#include "sad/common.h"
#include "sad/disk.h"
#include "sad/macro.h"

#define REGISTER_ONI_CMD(cmd, ...) REGISTER(cmd, oni_parser(), DEFER(__VA_ARGS__))

namespace pain::sad {
argparse::ArgumentParser& program();
}
namespace pain::sad::oni {
argparse::ArgumentParser& oni_parser() {
    static argparse::ArgumentParser s_oni_parser("oni", "1.0", argparse::default_arguments::none);
    return s_oni_parser;
}

EXECUTE(program().add_subparser(oni_parser()));
EXECUTE(oni_parser()
            .add_description("manage chunks and disks on Oni")
            .add_argument("--host")
            .default_value(std::string("127.0.0.1:8101")));

// NOLINTNEXTLINE(readability-identifier-naming)
static std::map<std::string, std::function<Status(argparse::ArgumentParser&)>> subcommands = {};

void add(const std::string& name, std::function<Status(argparse::ArgumentParser& parser)> func) {
    std::string normalized_name;
    for (auto c : name) {
        if (c == '_') {
            c = '-';
        }
        normalized_name += c;
    }
    subcommands[normalized_name] = func;
}

Status execute(argparse::ArgumentParser& parser) {
    for (const auto& [name, func] : subcommands) {
        if (parser.is_subcommand_used(name)) {
            SPAN(span, name);
            return func(parser.at<argparse::ArgumentParser>(name));
        }
    }
    std::cerr << parser;
    std::exit(1);
}

using namespace proto::oni;

void chunk_argument(argparse::ArgumentParser& parser) {
    parser.add_argument("-c", "--chunk-id").required().help("48 hexadecimal digits from the assigned ChunkID");
}

Status encode_id(const std::string& text, proto::ChunkID* result) {
    ChunkID id;
    auto status = ChunkID::from_str(text, &id);
    if (status.ok()) {
        common::to_proto(id, result);
    }
    return status;
}

template <class Request, class Response>
using Method =
    void (OniService::*)(google::protobuf::RpcController*, const Request*, Response*, google::protobuf::Closure*);

template <class Request, class Response>
Status call(argparse::ArgumentParser& args, Method<Request, Response> method, Request request) {
    if constexpr (requires { request.mutable_chunk_id(); }) {
        auto status = encode_id(args.get<std::string>("--chunk-id"), request.mutable_chunk_id());
        if (!status.ok()) {
            return status;
        }
    }
    brpc::Channel channel;
    brpc::ChannelOptions options;
    constexpr int connect_timeout_ms = 2000;
    constexpr int timeout_ms = 10000;
    options.connect_timeout_ms = connect_timeout_ms;
    options.timeout_ms = timeout_ms;
    options.max_retry = 0;
    if (channel.Init(args.get<std::string>("--host").c_str(), &options) != 0) {
        return Status(PAIN_ERR_UNAVAILABLE, "Fail to initialize channel");
    }

    brpc::Controller cntl;
    inject_tracer(&cntl);
    if constexpr (std::is_same_v<Request, AppendChunkRequest>) {
        auto data = args.get<std::string>("--data");
        request.set_length(data.size());
        cntl.request_attachment().append(data);
    }
    Response response;
    OniService::Stub stub(&channel);
    (stub.*method)(&cntl, &request, &response, nullptr);
    if (cntl.Failed()) {
        return common::rpc_status(cntl);
    }

    if constexpr (std::is_same_v<Response, ListChunkResponse>) {
        Json ids = Json::array();
        for (const auto& encoded : response.chunk_ids()) {
            ChunkID id;
            auto status = common::from_proto(encoded, &id);
            if (!status.ok()) {
                return status;
            }
            ids.push_back(id.str());
        }
        print(cntl, &response, [&](Json& out) {
            out["chunk_ids"] = std::move(ids);
        });
    } else if constexpr (std::is_same_v<Response, ReadChunkResponse>) {
        const auto output = args.get<std::string>("--output");
        auto bytes = cntl.response_attachment().to_string();
        if (output != "-") {
            std::ofstream file(output, std::ios::binary);
            file.write(bytes.data(), bytes.size());
            file.close();
            if (!file) {
                return Status(PAIN_ERR_IO_ERROR, "Cannot write %s", output.c_str());
            }
        }
        print(cntl, &response);
        if (output == "-") {
            fmt::print("{}\n", bytes);
        }
    } else {
        print(cntl, &response);
    }
    return Status::OK();
}

REGISTER_ONI_CMD(add_disk, disk_arguments);
COMMAND(add_disk) {
    AddDiskRequest request;
    auto status = read_disks(args, &request);
    return status.ok() ? call(args, &OniService::AddDisk, std::move(request)) : status;
}

REGISTER_ONI_CMD(create_chunk, [](argparse::ArgumentParser& parser) {
    parser.add_description("create a replica with its assigned ID");
    chunk_argument(parser);
    parser.add_argument("--oni-id").required().scan<'u', uint32_t>();
});
COMMAND(create_chunk) {
    CreateChunkRequest request;
    request.mutable_chunk_options()->set_oni_id(args.get<uint32_t>("--oni-id"));
    return call(args, &OniService::CreateChunk, std::move(request));
}

REGISTER_ONI_CMD(append_chunk, [](argparse::ArgumentParser& parser) {
    parser.add_description("append chunk");
    chunk_argument(parser);
    parser.add_argument("-o", "--offset").default_value(0UL).scan<'u', uint64_t>();
    parser.add_argument("-d", "--data").required().help("data to append");
});
COMMAND(append_chunk) {
    AppendChunkRequest request;
    request.set_offset(args.get<uint64_t>("--offset"));
    return call(args, &OniService::AppendChunk, std::move(request));
}

REGISTER_ONI_CMD(list_chunk, [](argparse::ArgumentParser& parser) {
    parser.add_description("list chunks starting at an inclusive ChunkID");
    parser.add_argument("--start");
    parser.add_argument("--limit").default_value(10U).scan<'u', uint32_t>();
});
COMMAND(list_chunk) {
    ListChunkRequest request;
    if (args.is_used("--start")) {
        auto status = encode_id(args.get<std::string>("--start"), request.mutable_start());
        if (!status.ok()) {
            return status;
        }
    }
    request.set_limit(args.get<uint32_t>("--limit"));
    return call(args, &OniService::ListChunk, std::move(request));
}

REGISTER_ONI_CMD(read_chunk, [](argparse::ArgumentParser& parser) {
    parser.add_description("read chunk");
    chunk_argument(parser);
    parser.add_argument("--offset").default_value(0UL).scan<'u', uint64_t>();
    parser.add_argument("-l", "--length").default_value(1024U).scan<'u', uint32_t>();
    parser.add_argument("-o", "--output").default_value(std::string("-"));
});
COMMAND(read_chunk) {
    ReadChunkRequest request;
    request.set_offset(args.get<uint64_t>("--offset"));
    request.set_length(args.get<uint32_t>("--length"));
    return call(args, &OniService::ReadChunk, std::move(request));
}

REGISTER_ONI_CMD(seal_chunk, chunk_argument);
COMMAND(seal_chunk) {
    return call(args, &OniService::QueryAndSealChunk, QueryAndSealChunkRequest{});
}

REGISTER_ONI_CMD(remove_chunk, chunk_argument);
COMMAND(remove_chunk) {
    return call(args, &OniService::RemoveChunk, RemoveChunkRequest{});
}

REGISTER_ONI_CMD(query_chunk, chunk_argument);
COMMAND(query_chunk) {
    return call(args, &OniService::QueryChunk, QueryChunkRequest{});
}

} // namespace pain::sad::oni
