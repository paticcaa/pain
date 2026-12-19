#include <pain/base/tracer.h>
#include <argparse/argparse.hpp>
#include "common/cluster/identity.h"
#include "common/cluster/rpc.h"
#include "sad/common.h"
#include "sad/macro.h"

#define REGISTER_ASURA_CMD(cmd, ...) REGISTER(cmd, asura_parser, DEFER(__VA_ARGS__))

namespace pain::sad {
argparse::ArgumentParser& program();
}
namespace pain::sad::asura {
// NOLINTNEXTLINE
argparse::ArgumentParser asura_parser("asura", "1.0", argparse::default_arguments::none);

EXECUTE(program().add_subparser(asura_parser));
EXECUTE(asura_parser.add_description("send cmd to asura server")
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

using namespace proto::asura;

template <typename Request, typename Response>
Status execute_rpc(argparse::ArgumentParser& args, cluster::Method<Request, Response> method, const Request& request) {
    brpc::Channel channel;
    constexpr int timeout_ms = 10000;
    auto status = cluster::connect(&channel, args.get<std::string>("--host"), timeout_ms);
    if (!status.ok()) {
        return status;
    }
    brpc::Controller controller;
    pain::inject_tracer(&controller);
    Response response;
    status = cluster::call(channel, controller, method, request, &response);
    if (status.ok()) {
        print(controller, &response);
    }
    return status;
}

REGISTER_ASURA_CMD(get_cluster, [](argparse::ArgumentParser& parser) {
    parser.add_description("Show cluster membership, heartbeat status and pool placement");
});
COMMAND(get_cluster) {
    return execute_rpc(args, &AsuraService::GetCluster, GetClusterRequest{});
}

REGISTER_ASURA_CMD(register_node, [](argparse::ArgumentParser& parser) {
    parser.add_description("Provision and register a node before starting it");
    parser.add_argument("--cluster-id").required();
    parser.add_argument("--role").required().choices("ms", "cs");
    parser.add_argument("--endpoint").required();
    parser.add_argument("--identity-file").required();
});
COMMAND(register_node) {
    RegisterNodeRequest request;
    auto role = args.get<std::string>("--role") == "ms" ? MS : CS;
    auto status = cluster::provision(args.get<std::string>("--identity-file"),
                                     args.get<std::string>("--cluster-id"),
                                     role,
                                     args.get<std::string>("--endpoint"),
                                     request.mutable_identity());
    if (!status.ok()) {
        return status;
    }
    return execute_rpc(args, &AsuraService::RegisterNode, request);
}

REGISTER_ASURA_CMD(initialize_cluster, [](argparse::ArgumentParser& parser) {
    parser.add_description("Initialize a cluster after the registered MS and CS have joined");
    parser.add_argument("--cluster-id").required();
});
COMMAND(initialize_cluster) {
    InitializeClusterRequest request;
    request.set_cluster_id(args.get<std::string>("--cluster-id"));
    return execute_rpc(args, &AsuraService::InitializeCluster, request);
}

REGISTER_ASURA_CMD(create_pool, [](argparse::ArgumentParser& parser) {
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
    return execute_rpc(args, &AsuraService::CreatePool, request);
}

REGISTER_ASURA_CMD(get_pool, [](argparse::ArgumentParser& parser) {
    parser.add_description("Query pool readiness, ranges, peers and leaders");
    parser.add_argument("--name").required();
});
COMMAND(get_pool) {
    GetPoolRequest request;
    request.set_name(args.get<std::string>("--name"));
    return execute_rpc(args, &AsuraService::GetPool, request);
}

} // namespace pain::sad::asura
