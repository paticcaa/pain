#include <pain/file_system.h>
#include <algorithm>
#include <chrono>
#include <thread>
#include "yama/sdk/rpc_client.h"

namespace pain {
namespace {
using namespace std::chrono_literals;
using proto::yama::YamaService;
using Clock = std::chrono::steady_clock;
constexpr std::chrono::milliseconds RPC_TIMEOUT = 20s;
constexpr auto READY_TIMEOUT = 60s;
constexpr auto POLL_INTERVAL = 400ms;

Status get_pool(brpc::Channel& channel,
                const char* name,
                proto::yama::Pool* routes,
                std::chrono::milliseconds timeout = RPC_TIMEOUT) {
    proto::yama::GetPoolRequest request;
    proto::yama::GetPoolResponse response;
    brpc::Controller controller;
    controller.set_timeout_ms(timeout.count());
    request.set_name(name);
    auto status = yama::call_rpc(channel, controller, &YamaService::GetPool, request, &response);
    if (status.ok()) {
        routes->Swap(response.mutable_pool());
    }
    return status;
}
} // namespace

FileSystem::FileSystem(std::unique_ptr<brpc::Channel> yama) : _yama(std::move(yama)) {}
FileSystem::~FileSystem() = default;

Status FileSystem::create(const char* uri, FileSystem** fs) {
    if (uri == nullptr || fs == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "RootServer address and output are required");
    }
    auto channel = std::make_unique<brpc::Channel>();
    auto status = yama::connect(channel.get(), uri, RPC_TIMEOUT.count());
    if (status.ok()) {
        *fs = new FileSystem(std::move(channel));
    }
    return status;
}

Status FileSystem::create_pool(const char* name, Pool** pool) {
    return create_pool(name, {}, pool);
}

Status FileSystem::create_pool(const char* name, const PoolOptions& options, Pool** pool) {
    if (name == nullptr || *name == '\0' || pool == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Pool name and output are required");
    }
    proto::yama::CreatePoolRequest request;
    proto::yama::CreatePoolResponse response;
    brpc::Controller controller;
    request.set_name(name);
    if (options.replica_count.has_value()) {
        request.set_replica_count(*options.replica_count);
    }
    request.mutable_split_keys()->Assign(options.split_keys.begin(), options.split_keys.end());
    auto status = yama::call_rpc(*_yama, controller, &YamaService::CreatePool, request, &response);
    if (!status.ok()) {
        return status;
    }

    // Placement is immediate, but the replicas start and elect leaders asynchronously.
    auto& routes = *response.mutable_pool();
    status = wait_for_pool(name, routes, Clock::now() + READY_TIMEOUT);
    return status.ok() ? Pool::from_routes(std::move(routes), pool) : status;
}

Status FileSystem::wait_for_pool(const char* name, proto::yama::Pool& routes, Clock::time_point deadline) {
    const auto id = routes.id();
    const auto cluster_id = routes.cluster_id();
    while (!routes.ready()) {
        std::this_thread::sleep_until(std::min(deadline, Clock::now() + POLL_INTERVAL));
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
        if (remaining <= 0ms) {
            return Status(PAIN_ERR_TIMEOUT, "Timed out waiting for pool %s", name);
        }
        auto status = get_pool(*_yama, name, &routes, std::min(remaining, RPC_TIMEOUT));
        if (!status.ok()) {
            return status;
        }
        if (routes.cluster_id() != cluster_id || routes.id() != id) {
            return Status(PAIN_ERR_STALE, "Pool %s was replaced during creation", name);
        }
    }
    return Status::OK();
}

Status FileSystem::open_pool(const char* name, Pool** pool) {
    if (name == nullptr || *name == '\0' || pool == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Pool name and output are required");
    }
    proto::yama::Pool routes;
    auto status = get_pool(*_yama, name, &routes);
    return status.ok() ? Pool::from_routes(std::move(routes), pool) : status;
}

} // namespace pain
