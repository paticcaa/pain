#include <braft/util.h>
#include <brpc/closure_guard.h>
#include <butil/fd_guard.h>
#include <butil/files/scoped_temp_dir.h>
#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <array>
#include <atomic>
#include <filesystem>
#include "pain/proto/asura.pb.h"
#include "common/cluster/server.h"
#include "yama/sdk/rpc_client.h"
#include "yama/server.h"

namespace pain::yama {
namespace {
using namespace std::chrono_literals;
using namespace proto::yama;

struct Peer {
    YamaServer::Options options;
    std::unique_ptr<YamaServer> server;
    brpc::Channel channel;

    Status start() {
        server = std::make_unique<YamaServer>();
        auto status = server->start(options);
        if (status.ok()) {
            options.create_if_missing = false;
        }
        return status;
    }

    template <class Request, class Response>
    Status rpc(Method<Request, Response> method, const Request& request, Response* response) {
        brpc::Controller controller;
        return call_rpc(channel, controller, method, request, response);
    }

    Status describe(GetClusterResponse* cluster) {
        return rpc(&YamaService::GetCluster, {}, cluster);
    }

    int health(const char* path = "/health") const {
        brpc::Channel http;
        brpc::ChannelOptions opts;
        opts.protocol = brpc::PROTOCOL_HTTP;
        if (http.Init(options.listen_address.c_str(), &opts) != 0) {
            return 0;
        }
        brpc::Controller controller;
        controller.http_request().uri() = path;
        http.CallMethod(nullptr, &controller, nullptr, nullptr, nullptr);
        return controller.http_response().status_code();
    }
};

class YamaServerTest : public testing::Test {
protected:
    void SetUp() override {
        ASSERT_FALSE(gflags::SetCommandLineOption("raft_enable_leader_lease", "true").empty());
        ASSERT_TRUE(_dir.CreateUniqueTempDir());
        std::array<butil::fd_guard, 3> sockets;
        std::string peers;
        for (size_t i = 0; i < _peers.size(); ++i) {
            butil::EndPoint address;
            ASSERT_EQ(butil::str2endpoint("127.0.0.1:0", &address), 0);
            sockets[i].reset(butil::tcp_listen(address));
            ASSERT_EQ(butil::get_local_side(sockets[i], &address), 0);
            auto& options = _peers[i].options;
            options.cluster_id = 1;
            options.listen_address = butil::endpoint2str(address).c_str();
            options.data_path = _dir.path().Append(std::to_string(i)).value();
            options.create_if_missing = true;
            if (!peers.empty()) {
                peers += ',';
            }
            peers += options.listen_address;
        }
        for (auto& peer : _peers) {
            peer.options.peers = peers;
            ASSERT_TRUE(connect(&peer.channel, peer.options.listen_address, 3000).ok());
        }
    }

    Peer* wait_for_leader(GetClusterResponse* cluster) {
        auto deadline = std::chrono::steady_clock::now() + 12s;
        while (std::chrono::steady_clock::now() < deadline) {
            for (auto& peer : _peers) {
                if (peer.server && peer.describe(cluster).ok()) {
                    return &peer;
                }
            }
            std::this_thread::sleep_for(20ms);
        }
        return nullptr;
    }

    gflags::FlagSaver _flags;
    butil::ScopedTempDir _dir;
    std::array<Peer, 3> _peers;
};

TEST_F(YamaServerTest, RegistrationSurvivesLeaderLossAndRestart) {
    for (auto& peer : _peers) {
        auto status = peer.start();
        ASSERT_TRUE(status.ok()) << status;
    }
    GetClusterResponse cluster;
    auto* first = wait_for_leader(&cluster);
    ASSERT_NE(first, nullptr);
    EXPECT_EQ(first->health(), brpc::HTTP_STATUS_OK);
    ASSERT_EQ(cluster.cluster_id(), 1);
    struct Asura : proto::asura::AsuraService {
        void Heartbeat(google::protobuf::RpcController* controller,
                       const proto::asura::HeartbeatRequest*,
                       proto::asura::HeartbeatResponse* response,
                       google::protobuf::Closure* done) override {
            brpc::ClosureGuard guard(done);
            if (!available) {
                controller->SetFailed("Asura unavailable");
                return;
            }
            response->set_cluster_id(1);
            response->set_asura_id(1);
        }
        std::atomic<bool> available = true;
    } asura;
    brpc::Server server;
    ASSERT_EQ(server.AddService(&asura, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_TRUE(common::start_server(server, "127.0.0.1:0", -1).ok());
    auto wait_for_online = [&](Peer* peer) {
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (std::chrono::steady_clock::now() < deadline) {
            if (peer->describe(&cluster).ok() && cluster.nodes_size() == 1 && cluster.nodes(0).online()) {
                return true;
            }
            std::this_thread::sleep_for(20ms);
        }
        return false;
    };
    RegisterNodeRequest request;
    request.mutable_node()->set_role(ROLE_ASURA);
    request.mutable_node()->set_endpoint(butil::endpoint2str(server.listen_address()).c_str());
    RegisterNodeResponse registration;
    for (auto& peer : _peers) {
        EXPECT_EQ(peer.health("/health?replica=1"), brpc::HTTP_STATUS_OK);
        if (&peer != first) {
            EXPECT_EQ(peer.health(), brpc::HTTP_STATUS_SERVICE_UNAVAILABLE);
            GetClusterResponse ignored;
            EXPECT_EQ(peer.describe(&ignored).error_code(), PAIN_ERR_UNAVAILABLE);
            EXPECT_EQ(peer.rpc(&YamaService::RegisterNode, request, &registration).error_code(), PAIN_ERR_UNAVAILABLE);
        }
    }
    // Keep one naming-service channel open through the election.
    Peer client;
    ASSERT_TRUE(connect(&client.channel, "list://" + first->options.peers, 3000).ok());
    // The leader's business error is final, even when more retries are available.
    brpc::Controller controller;
    InitializeClusterResponse init;
    auto init_status = call_rpc(client.channel, controller, &YamaService::InitializeCluster, {}, &init);
    ASSERT_EQ(init_status.error_code(), PAIN_ERR_UNAVAILABLE);
    EXPECT_EQ(controller.ErrorCode(), PAIN_ERR_UNAVAILABLE);
    EXPECT_EQ(butil::endpoint2str(controller.remote_side()).c_str(), first->options.listen_address);
    EXPECT_LT(controller.retried_count(), static_cast<int>(_peers.size()));
    ASSERT_TRUE(client.rpc(&YamaService::RegisterNode, request, &registration).ok());
    ASSERT_EQ(registration.node().id(), 1);
    ASSERT_TRUE(wait_for_online(first));

    // The new leader must establish liveness independently of the old one.
    asura.available = false;
    first->server.reset();
    auto* second = wait_for_leader(&cluster);
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(second->health(), brpc::HTTP_STATUS_OK);
    ASSERT_EQ(cluster.nodes_size(), 1);
    EXPECT_EQ(cluster.nodes(0).node().SerializeAsString(), registration.node().SerializeAsString());
    EXPECT_FALSE(cluster.nodes(0).online());
    EXPECT_EQ(cluster.nodes(0).last_heartbeat_ms(), 0);
    asura.available = true;
    ASSERT_TRUE(wait_for_online(second));
    server.Stop(0);
    server.Join();
    ASSERT_TRUE(client.rpc(&YamaService::RegisterNode, request, &registration).ok());
    EXPECT_EQ(registration.node().id(), 1);
    request.mutable_node()->set_endpoint("127.0.0.1:8002");
    ASSERT_TRUE(client.rpc(&YamaService::RegisterNode, request, &registration).ok());
    EXPECT_EQ(registration.node().id(), 2);

    // Recover from a checkpoint with the old leader still one update behind.
    braft::SynchronizedClosure snapshot;
    second->server->_rsm->_node->snapshot(&snapshot);
    snapshot.wait();
    ASSERT_TRUE(snapshot.status().ok()) << snapshot.status();
    for (auto& peer : _peers) {
        peer.server.reset();
    }
    for (auto* peer : {first, second}) {
        auto status = peer->start();
        ASSERT_TRUE(status.ok()) << status;
    }
    auto* restarted = wait_for_leader(&cluster);
    ASSERT_NE(restarted, nullptr);
    ASSERT_EQ(cluster.nodes_size(), 2);
    ASSERT_TRUE(restarted->rpc(&YamaService::RegisterNode, request, &registration).ok());
    EXPECT_EQ(registration.node().id(), 2);
    request.mutable_node()->set_endpoint("127.0.0.1:8003");
    ASSERT_TRUE(restarted->rpc(&YamaService::RegisterNode, request, &registration).ok());
    EXPECT_EQ(registration.node().id(), 3);

    (restarted == first ? second : first)->server.reset();
    auto deadline = std::chrono::steady_clock::now() + 5s;
    while (restarted->describe(&cluster).ok() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(20ms);
    }
    EXPECT_EQ(restarted->describe(&cluster).error_code(), PAIN_ERR_UNAVAILABLE);
    EXPECT_EQ(restarted->health(), brpc::HTTP_STATUS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(restarted->rpc(&YamaService::RegisterNode, request, &registration).error_code(), PAIN_ERR_UNAVAILABLE);
}

TEST_F(YamaServerTest, RejectsInvalidPeersAndMissingState) {
    auto& peer = _peers.front();
    peer.options.peers = _peers.back().options.listen_address;
    EXPECT_EQ(peer.start().error_code(), PAIN_ERR_INVALID_ARGUMENT);
    peer.options.peers = peer.options.listen_address + "," + peer.options.listen_address;
    EXPECT_EQ(peer.start().error_code(), PAIN_ERR_INVALID_ARGUMENT);
    peer.options.peers.clear();
    peer.options.create_if_missing = false;
    EXPECT_EQ(peer.start().error_code(), PAIN_ERR_FAILED_PRECONDITION);
    peer.options.create_if_missing = true;
    ASSERT_TRUE(peer.start().ok());
    GetClusterResponse cluster;
    ASSERT_EQ(wait_for_leader(&cluster), &peer);
    peer.server.reset();
    peer.options.cluster_id = 2;
    peer.options.create_if_missing = true;
    EXPECT_EQ(peer.start().error_code(), PAIN_ERR_FAILED_PRECONDITION);
    peer.options.cluster_id = 1;
    const auto base = std::filesystem::path(peer.options.data_path) / "yama-1";
    for (const auto* file : {"raft_meta/raft_meta", "log/log_meta", "db/CURRENT"}) {
        std::filesystem::rename(base / file, base / "saved");
        EXPECT_EQ(peer.start().error_code(), PAIN_ERR_FAILED_PRECONDITION) << file;
        std::filesystem::rename(base / "saved", base / file);
    }
}

} // namespace
} // namespace pain::yama
