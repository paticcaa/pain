#include <pain/file_system.h>
#include <algorithm>
#include <chrono>
#include <thread>
#include "common/cluster/rpc.h"

namespace pain {
namespace {
using namespace std::chrono_literals;
using proto::asura::AsuraService;
using Clock = std::chrono::steady_clock;
constexpr std::chrono::milliseconds RPC_TIMEOUT = 20s;
constexpr auto READY_TIMEOUT = 60s;
constexpr auto POLL_INTERVAL = 400ms;

Status get_pool(brpc::Channel& channel,
                const char* name,
                proto::asura::Pool* routes,
                std::chrono::milliseconds timeout = RPC_TIMEOUT) {
    proto::asura::GetPoolRequest request;
    proto::asura::GetPoolResponse response;
    brpc::Controller controller;
    controller.set_timeout_ms(timeout.count());
    request.set_name(name);
    auto status = common::call_asura(channel, controller, &AsuraService::GetPool, request, &response);
    if (status.ok()) {
        routes->Swap(response.mutable_pool());
    }
    return status;
}
} // namespace

FileSystem::FileSystem(std::unique_ptr<brpc::Channel> asura) : _asura(std::move(asura)) {}
FileSystem::~FileSystem() = default;

Status FileSystem::create(const char* uri, FileSystem** fs) {
    if (uri == nullptr || fs == nullptr) {
        return Status(EINVAL, "RootServer address and output are required");
    }
    auto channel = std::make_unique<brpc::Channel>();
    auto status = common::connect_asura(channel.get(), uri, RPC_TIMEOUT.count());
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
        return Status(EINVAL, "Pool name and output are required");
    }
    proto::asura::CreatePoolRequest request;
    proto::asura::CreatePoolResponse response;
    brpc::Controller controller;
    request.set_name(name);
    if (options.replica_count.has_value()) {
        request.set_replica_count(*options.replica_count);
    }
    request.mutable_split_keys()->Assign(options.split_keys.begin(), options.split_keys.end());
    auto status = common::call_asura(*_asura, controller, &AsuraService::CreatePool, request, &response);
    if (!status.ok()) {
        return status;
    }

    // Placement is immediate, but the replicas start and elect leaders asynchronously.
    auto& routes = *response.mutable_pool();
    const auto id = routes.id();
    const auto deadline = Clock::now() + READY_TIMEOUT;
    while (!routes.ready()) {
        std::this_thread::sleep_until(std::min(deadline, Clock::now() + POLL_INTERVAL));
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
        if (remaining <= 0ms) {
            return Status(ETIMEDOUT, "Timed out waiting for pool %s", name);
        }
        status = get_pool(*_asura, name, &routes, std::min(remaining, RPC_TIMEOUT));
        if (!status.ok()) {
            return status;
        }
        if (routes.id() != id) {
            return Status(ESTALE, "Pool %s was replaced during creation", name);
        }
    }
    return Pool::from_routes(std::move(routes), pool);
}

Status FileSystem::open_pool(const char* name, Pool** pool) {
    if (name == nullptr || *name == '\0' || pool == nullptr) {
        return Status(EINVAL, "Pool name and output are required");
    }
    proto::asura::Pool routes;
    auto status = get_pool(*_asura, name, &routes);
    return status.ok() ? Pool::from_routes(std::move(routes), pool) : status;
}

} // namespace pain
