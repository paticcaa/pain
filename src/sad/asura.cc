#include <braft/route_table.h>
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <fmt/format.h>
#include <argparse/argparse.hpp>

#include <pain/base/tracer.h>
#include <pain/base/types.h>
#include "pain/proto/asura.pb.h"
#include "common/object_id_util.h"
#include "sad/common.h"
#include "sad/macro.h"

#define REGISTER_ASURA_CMD(cmd, ...) REGISTER(cmd, asura_parser(), DEFER(__VA_ARGS__))

namespace pain::sad {
argparse::ArgumentParser& program();
}
namespace pain::sad::asura {
// NOLINTNEXTLINE
argparse::ArgumentParser& asura_parser() {
    static argparse::ArgumentParser s_asura_parser("asura", "1.0", argparse::default_arguments::none);
    return s_asura_parser;
}

EXECUTE(program().add_subparser(asura_parser()));
EXECUTE(asura_parser()
            .add_description("query stream metadata on Asura (MS)")
            .add_argument("--host")
            .default_value(std::string("127.0.0.1:8001")));

// NOLINTNEXTLINE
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

REGISTER_ASURA_CMD(leader, [](argparse::ArgumentParser& parser) {
    parser.add_description("discover the leader of an Asura Raft group");
    parser.add_argument("--group").required();
    parser.add_argument("--peers").required().help("comma-separated list of Asura IP:port addresses");
});
COMMAND(leader) {
    SPAN(span);
    constexpr int timeout_ms = 500;
    const auto group = args.get<std::string>("--group");
    if (braft::rtb::update_configuration(group, args.get<std::string>("--peers")) != 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid Asura peer list");
    }
    auto status = braft::rtb::refresh_leader(group, timeout_ms);
    if (!status.ok()) {
        return status;
    }
    braft::PeerId leader;
    if (braft::rtb::select_leader(group, &leader) != 0 || leader.is_empty()) {
        return Status(PAIN_ERR_UNAVAILABLE, "No Asura leader");
    }
    Json out = {{"header", {{"status", 0}}}, {"leader", butil::endpoint2str(leader.addr).c_str()}};
    fmt::print("{}\n", out.dump(2));
    return Status::OK();
}

REGISTER_ASURA_CMD(open, [](argparse::ArgumentParser& parser) {
    parser.add_argument("--cluster-id").required().scan<'u', uint32_t>();
    parser.add_argument("--pool-id").required().scan<'u', uint32_t>();
    parser.add_argument("--partition-id").required().scan<'u', uint32_t>();
    parser.add_argument("--path").required();
    parser.add_argument("-c", "--create").default_value(false).implicit_value(true);
});
COMMAND(open) {
    SPAN(span);
    auto host = args.get<std::string>("--host");
    auto path = args.get<std::string>("--path");
    auto create = args.get<bool>("--create");
    brpc::Channel channel;
    brpc::ChannelOptions options;
    options.connect_timeout_ms = 2000; // NOLINT(readability-magic-numbers)
    options.timeout_ms = 10000;        // NOLINT(readability-magic-numbers)
    options.max_retry = 0;
    if (channel.Init(host.c_str(), &options) != 0) {
        return Status(PAIN_ERR_UNAVAILABLE, "Fail to initialize channel");
    }

    brpc::Controller cntl;
    pain::proto::asura::OpenFileRequest request;
    pain::proto::asura::OpenFileResponse response;
    pain::proto::asura::AsuraService::Stub stub(&channel);
    pain::inject_tracer(&cntl);

    using pain::proto::asura::OpenFlag;
    request.set_path(path);
    request.set_cluster_id(args.get<uint32_t>("--cluster-id"));
    request.set_pool_id(args.get<uint32_t>("--pool-id"));
    request.set_partition_id(args.get<uint32_t>("--partition-id"));
    if (create) {
        request.set_flags(OpenFlag::OPEN_CREATE | OpenFlag::OPEN_APPEND);
    }

    stub.OpenFile(&cntl, &request, &response, nullptr);
    if (cntl.Failed()) {
        return Status(cntl.ErrorCode(), cntl.ErrorText());
    }

    FileID id;
    auto status = common::from_proto(response.file_info().file_id(), &id);
    if (!status.ok()) {
        return status;
    }
    print(cntl, &response, [&](Json& out) {
        out["file_info"]["file_id"] = id.str();
    });
    return Status::OK();
}

} // namespace pain::sad::asura
