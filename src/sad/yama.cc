#include <pain/base/tracer.h>
#include <argparse/argparse.hpp>
#include "sad/common.h"
#include "sad/macro.h"
#include "yama/sdk/rpc_client.h"

#define REGISTER_YAMA_CMD(cmd, ...) REGISTER(cmd, yama_parser, DEFER(__VA_ARGS__))

namespace pain::sad {
argparse::ArgumentParser& program();
}
namespace pain::sad::yama {
// NOLINTNEXTLINE
argparse::ArgumentParser yama_parser("yama", "1.0", argparse::default_arguments::none);

EXECUTE(program().add_subparser(yama_parser));
EXECUTE(yama_parser.add_description("manage the cluster and pools on Yama (RS)")
            .add_argument("--host")
            .default_value(std::string("127.0.0.1:8201")));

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

using namespace proto::yama;

template <typename Request, typename Response>
Status
execute_rpc(argparse::ArgumentParser& args, pain::yama::Method<Request, Response> method, const Request& request) {
    brpc::Channel channel;
    constexpr int timeout_ms = 10000;
    auto status = pain::yama::connect(&channel, args.get<std::string>("--host"), timeout_ms);
    if (!status.ok()) {
        return status;
    }
    brpc::Controller controller;
    pain::inject_tracer(&controller);
    Response response;
    status = pain::yama::call_rpc(channel, controller, method, request, &response);
    if (status.ok()) {
        print(controller, &response);
    }
    return status;
}

REGISTER_YAMA_CMD(get_cluster, [](argparse::ArgumentParser& parser) {
    parser.add_description("Show cluster membership, heartbeat status and pool placement");
});
COMMAND(get_cluster) {
    return execute_rpc(args, &YamaService::GetCluster, GetClusterRequest{});
}

REGISTER_YAMA_CMD(register_node, [](argparse::ArgumentParser& parser) {
    parser.add_description("Register an MS or CS before starting it");
    parser.add_argument("--role").required().choices("ms", "cs");
    parser.add_argument("--endpoint").required();
    parser.add_argument("--id").scan<'u', uint32_t>().help("Rebind an existing offline node of this role");
});
COMMAND(register_node) {
    RegisterNodeRequest request;
    request.mutable_node()->set_role(args.get<std::string>("--role") == "ms" ? MS : CS);
    request.mutable_node()->set_endpoint(args.get<std::string>("--endpoint"));
    if (args.is_used("--id")) {
        const auto id = args.get<uint32_t>("--id");
        if (id == 0) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Node ID must be positive");
        }
        request.mutable_node()->set_id(id);
    }
    return execute_rpc(args, &YamaService::RegisterNode, request);
}

REGISTER_YAMA_CMD(initialize_cluster, [](argparse::ArgumentParser& parser) {
    parser.add_description("Initialize a cluster after the registered MS and CS have joined");
});
COMMAND(initialize_cluster) {
    return execute_rpc(args, &YamaService::InitializeCluster, InitializeClusterRequest{});
}

REGISTER_YAMA_CMD(create_pool, [](argparse::ArgumentParser& parser) {
    parser.add_description("Record a pool placement plan");
    parser.add_argument("--name").required();
    parser.add_argument("--replicas").scan<'u', uint32_t>();
    parser.add_argument("--split-key").append().help("Repeat for each increasing path boundary");
});
COMMAND(create_pool) {
    CreatePoolRequest request;
    request.set_name(args.get<std::string>("--name"));
    if (args.is_used("--replicas")) {
        request.set_replica_count(args.get<uint32_t>("--replicas"));
    }
    if (args.is_used("--split-key")) {
        for (const auto& key : args.get<std::vector<std::string>>("--split-key")) {
            request.add_split_keys(key);
        }
    }
    return execute_rpc(args, &YamaService::CreatePool, request);
}

REGISTER_YAMA_CMD(get_pool, [](argparse::ArgumentParser& parser) {
    parser.add_description("Query pool readiness, ranges, peers and leaders");
    parser.add_argument("--name").required();
});
COMMAND(get_pool) {
    GetPoolRequest request;
    request.set_name(args.get<std::string>("--name"));
    return execute_rpc(args, &YamaService::GetPool, request);
}

} // namespace pain::sad::yama
