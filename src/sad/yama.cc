#include <butil/strings/string_util.h>
#include <pain/base/tracer.h>
#include <argparse/argparse.hpp>
#include "sad/common.h"
#include "sad/disk.h"
#include "sad/macro.h"
#include "yama/sdk/rpc_client.h"

#define REGISTER_YAMA_CMD(cmd, ...) REGISTER(cmd, yama_parser(), __VA_ARGS__)

namespace pain::sad {
argparse::ArgumentParser& program();
}
namespace pain::sad::yama {
argparse::ArgumentParser& yama_parser() {
    static argparse::ArgumentParser s_yama_parser("yama", "1.0", argparse::default_arguments::none);
    return s_yama_parser;
}

EXECUTE(program().add_subparser(yama_parser()));
EXECUTE(yama_parser()
            .add_description("manage the cluster and pools on Yama")
            .add_argument("--host")
            .default_value(std::string("127.0.0.1:8201")));

static std::map<std::string, std::function<Status(argparse::ArgumentParser&)>> g_subcommands = {};

void add(const std::string& name, std::function<Status(argparse::ArgumentParser& parser)> func) {
    std::string normalized_name;
    for (auto c : name) {
        if (c == '_') {
            c = '-';
        }
        normalized_name += c;
    }
    g_subcommands[normalized_name] = func;
}

Status execute(argparse::ArgumentParser& parser) {
    for (const auto& [name, func] : g_subcommands) {
        if (parser.is_subcommand_used(name)) {
            SPAN(span, name);
            return func(parser.at<argparse::ArgumentParser>(name));
        }
    }
    std::cerr << parser;
    std::exit(1);
}

using namespace proto::yama;

// Match the lowercase --role values in both single-node and cluster output.
void format_roles(Json& out) {
    auto lowercase = [](Json& member) {
        auto& role = member.at("node").at("role").get_ref<std::string&>();
        StringToLowerASCII(&role);
    };
    if (out.contains("node")) {
        lowercase(out);
    }
    if (auto nodes = out.find("nodes"); nodes != out.end()) {
        for (auto& member : *nodes) {
            lowercase(member);
        }
    }
}

template <typename Request, typename Response>
Status
execute_rpc(argparse::ArgumentParser& args, pain::yama::Method<Request, Response> method, const Request& request) {
    brpc::Channel channel;
    constexpr int kTimeoutMs = 10000;
    auto status = pain::yama::connect(&channel, args.get<std::string>("--host"), kTimeoutMs);
    if (!status.ok()) {
        return status;
    }
    brpc::Controller controller;
    pain::inject_tracer(&controller);
    Response response;
    status = pain::yama::call_rpc(channel, controller, method, request, &response);
    if (status.ok()) {
        print(controller, &response, format_roles);
    }
    return status;
}

REGISTER_YAMA_CMD(get_cluster, [](argparse::ArgumentParser& parser) {
    parser.add_description("Show cluster membership, heartbeat status and pool placement");
});
COMMAND(get_cluster) {
    return execute_rpc(args, &YamaService::GetCluster, GetClusterRequest{});
}

REGISTER_YAMA_CMD(add_disk, disk_arguments);
COMMAND(add_disk) {
    AddDiskRequest request;
    auto status = read_disks(args, &request);
    return status.ok() ? execute_rpc(args, &YamaService::AddDisk, request) : status;
}

REGISTER_YAMA_CMD(register_node, [](argparse::ArgumentParser& parser) {
    parser.add_description("Register an Asura or Oni instance before starting it");
    parser.add_argument("--role").required().choices("asura", "oni");
    parser.add_argument("--endpoint").required();
    parser.add_argument("--machine").default_value(std::string()).help("Host of this Oni instance");
    parser.add_argument("--rack").default_value(std::string());
    parser.add_argument("--zone").default_value(std::string()).help("Availability zone");
    parser.add_argument("--region").default_value(std::string()).help("Geographic region");
    parser.add_argument("--disks").help("Initial Oni disk numbers, e.g. 0,2,5");
    parser.add_argument("--id").scan<'u', uint32_t>().help("Rebind an existing offline node of this role");
});
COMMAND(register_node) {
    RegisterNodeRequest request;
    request.mutable_node()->set_role(args.get<std::string>("--role") == "asura" ? ASURA : ONI);
    request.mutable_node()->set_endpoint(args.get<std::string>("--endpoint"));
    request.mutable_node()->set_host(args.get<std::string>("--machine"));
    request.mutable_node()->set_rack(args.get<std::string>("--rack"));
    request.mutable_node()->set_zone(args.get<std::string>("--zone"));
    request.mutable_node()->set_region(args.get<std::string>("--region"));
    if (args.is_used("--disks")) {
        auto status = parse_disks(args.get<std::string>("--disks"), request.mutable_node()->mutable_disks());
        if (!status.ok()) {
            return status;
        }
    }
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
    parser.add_description("Initialize a cluster after the registered Asura and Oni instances have joined");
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
