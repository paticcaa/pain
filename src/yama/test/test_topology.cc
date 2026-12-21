#include <brpc/closure_guard.h>
#include <gtest/gtest.h>
#include <pain/base/scope_exit.h>
#include <pain/base/uuid.h>
#include <pain/pain.h>
#include <pain/proto/asura.pb.h>
#include <atomic>
#include <future>
#include <set>
#include <thread>
#include <vector>
#include "common/cluster/heartbeat.h"
#include "common/cluster/range.h"
#include "common/cluster/server.h"
#include "yama/topology.h"
#include "yama/yama_service_impl.h"

namespace pain::yama {
namespace {
using namespace std::chrono_literals;
using namespace proto::yama;
using proto::yama::Pool;

constexpr int FIRST_MS_PORT = 8001;
constexpr int CS_PORT = 8101;

class TopologyTest : public testing::Test {
protected:
    GetClusterResponse describe() {
        GetClusterResponse result;
        _topology.describe(&result);
        return result;
    }

    static Node node(Role role, int port) {
        Node result;
        result.set_role(role);
        result.set_endpoint(fmt::format("127.0.0.1:{}", port));
        return result;
    }

    Status
    beat(const Node& member, const std::map<uint32_t, bool>& reports = {}, HeartbeatResponse* response = nullptr) {
        HeartbeatRequest request;
        request.set_cluster_id(_cluster_id);
        *request.mutable_node() = member;
        for (const auto& [id, leader] : reports) {
            auto* report = request.add_replicas();
            report->set_partition_id(id);
            report->set_leader(leader);
        }
        HeartbeatResponse ignored;
        return _topology.heartbeat(request, response != nullptr ? response : &ignored);
    }

    void bootstrap(int count, int first_ms_port = FIRST_MS_PORT) {
        for (int i = 0; i < count; ++i) {
            auto ms = node(MS, first_ms_port + i);
            ASSERT_TRUE(_topology.register_node(ms).ok());
            ASSERT_TRUE(beat(ms).ok());
            _ms.push_back(ms);
        }
        _cs = node(CS, CS_PORT);
        ASSERT_TRUE(_topology.register_node(_cs).ok());
        ASSERT_TRUE(beat(_cs).ok());
        ASSERT_TRUE(_topology.initialize().ok());
    }

    Topology::Clock::time_point _now;
    Topology _topology{5s, [this] {
                           return _now;
                       }};
    const std::string _cluster_id = describe().cluster_id();
    std::vector<Node> _ms;
    Node _cs;
};

TEST_F(TopologyTest, RegisterByRoleAndEndpointBeforeHeartbeat) {
    const auto cs = node(CS, CS_PORT);
    EXPECT_EQ(beat(cs).error_code(), PAIN_ERR_PERMISSION_DENIED);
    EXPECT_TRUE(describe().nodes().empty());
    EXPECT_EQ(_topology.register_node(node(UNKNOWN, CS_PORT)).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    for (const auto* endpoint : {"", "0.0.0.0:8101", "127.0.0.1:0", "not-an-address"}) {
        auto invalid = cs;
        invalid.set_endpoint(endpoint);
        EXPECT_EQ(_topology.register_node(invalid).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    }
    ASSERT_TRUE(_topology.register_node(cs).ok());
    ASSERT_TRUE(_topology.register_node(cs).ok());
    ASSERT_EQ(describe().nodes_size(), 1);
    EXPECT_EQ(_topology.register_node(node(MS, CS_PORT)).error_code(), PAIN_ERR_ALREADY_EXISTS);
    EXPECT_EQ(beat(node(MS, CS_PORT)).error_code(), PAIN_ERR_PERMISSION_DENIED);
    EXPECT_EQ(beat(node(CS, CS_PORT + 1)).error_code(), PAIN_ERR_PERMISSION_DENIED);
    EXPECT_EQ(beat(cs, {{1, true}}).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_FALSE(describe().nodes(0).online());
    ASSERT_TRUE(beat(cs).ok());
    EXPECT_TRUE(describe().nodes(0).online());
    _now += 5s;
    EXPECT_FALSE(describe().nodes(0).online());
    ASSERT_TRUE(beat(cs).ok());
    EXPECT_TRUE(describe().nodes(0).online());
}

TEST_F(TopologyTest, InitializeOnlyAfterAllMembersAreOnline) {
    CreatePoolRequest request;
    request.set_name("data");
    Pool result;
    EXPECT_EQ(_topology.create_pool(request, &result).error_code(), PAIN_ERR_UNAVAILABLE);
    EXPECT_EQ(_topology.initialize().error_code(), PAIN_ERR_UNAVAILABLE);
    auto ms = node(MS, FIRST_MS_PORT);
    ASSERT_TRUE(_topology.register_node(ms).ok());
    ASSERT_TRUE(beat(ms).ok());
    EXPECT_EQ(_topology.initialize().error_code(), PAIN_ERR_UNAVAILABLE);
    auto cs = node(CS, CS_PORT);
    ASSERT_TRUE(_topology.register_node(cs).ok());
    EXPECT_EQ(_topology.initialize().error_code(), PAIN_ERR_UNAVAILABLE);
    ASSERT_TRUE(beat(cs).ok());
    EXPECT_EQ(_topology.create_pool(request, &result).error_code(), PAIN_ERR_UNAVAILABLE);
    ASSERT_TRUE(_topology.initialize().ok());
    ASSERT_TRUE(_topology.initialize().ok());
    auto cluster = describe();
    EXPECT_TRUE(cluster.initialized());
    EXPECT_TRUE(cluster.pools().empty());
    EXPECT_EQ(_topology.get_pool("default", &result).error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_EQ(_topology.create_pool(request, &result).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    EXPECT_TRUE(describe().pools().empty());
}

TEST_F(TopologyTest, FileSystemRoutesTheSamePathThroughIndependentPools) {
    struct MetadataService : proto::asura::AsuraService {
        void OpenFile(google::protobuf::RpcController* controller,
                      const proto::asura::OpenFileRequest* request,
                      proto::asura::OpenFileResponse*,
                      google::protobuf::Closure* done) override {
            brpc::ClosureGuard guard(done);
            partition_id = request->partition_id();
            static_cast<brpc::Controller*>(controller)->SetFailed(PAIN_ERR_NOT_FOUND, "Missing path");
        }
        std::atomic<uint32_t> partition_id{0};
    } ms;
    YamaServiceImpl rs(_topology);
    brpc::Server server;
    ASSERT_EQ(server.AddService(&rs, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server.AddService(&ms, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_TRUE(common::start_server(server, "127.0.0.1:0", -1).ok());
    SCOPE_EXIT {
        server.Stop(0);
        server.Join();
    };

    FileSystem* fs = nullptr;
    const auto address = butil::endpoint2str(server.listen_address());
    ASSERT_TRUE(FileSystem::create(address.c_str(), &fs).ok());
    std::unique_ptr<FileSystem> fs_guard(fs);
    pain::Pool* pool = nullptr;
    EXPECT_EQ(fs->create_pool("logs", &pool).error_code(), PAIN_ERR_UNAVAILABLE);
    bootstrap(1, server.listen_address().port);
    EXPECT_EQ(fs->open_pool("logs", &pool).error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_TRUE(describe().pools().empty());
    EXPECT_EQ(fs->create_pool("logs", &pool).error_code(), PAIN_ERR_FAILED_PRECONDITION);

    CreatePoolRequest request;
    request.set_name("archive");
    request.set_replica_count(1);
    request.add_split_keys("/z");
    Pool archive;
    ASSERT_TRUE(_topology.create_pool(request, &archive).ok());
    EXPECT_EQ(fs->open_pool("archive", &pool).error_code(), PAIN_ERR_UNAVAILABLE);
    EXPECT_EQ(pool, nullptr);

    // The single MS can lead every assignment it receives from the RS.
    std::jthread reporter([this](std::stop_token stop) {
        HeartbeatResponse response;
        std::map<uint32_t, bool> reports;
        while (!stop.stop_requested()) {
            ASSERT_TRUE(beat(_ms.front(), reports, &response).ok());
            for (const auto& part : response.assignments()) {
                reports.emplace(part.id(), true);
            }
            std::this_thread::sleep_for(10ms);
        }
    });
    PoolOptions options{.replica_count = 1, .split_keys = {"/m"}};
    ASSERT_TRUE(fs->create_pool("logs", options, &pool).ok());
    std::unique_ptr<pain::Pool> logs(pool);
    ASSERT_TRUE(fs->open_pool("archive", &pool).ok());
    std::unique_ptr<pain::Pool> opened(pool);
    Pool routes;
    ASSERT_TRUE(_topology.get_pool("logs", &routes).ok());
    ASSERT_EQ(routes.partitions_size(), 2);
    EXPECT_EQ(routes.partitions(1).start_key(), "/m");
    EXPECT_EQ(describe().pools_size(), 2);

    FileStream* stream = nullptr;
    EXPECT_EQ(logs->open("/m", O_RDONLY, &stream).error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_EQ(ms.partition_id.load(), routes.partitions(1).id());
    EXPECT_EQ(opened->open("/m", O_RDONLY, &stream).error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_EQ(ms.partition_id.load(), archive.partitions(0).id());
}

TEST_F(TopologyTest, HeartbeatsReplaceAssignmentsAndRejectInvalidReportsAtomically) {
    bootstrap(1);
    CreatePoolRequest request;
    request.set_name("events");
    request.set_replica_count(1);
    request.add_split_keys("/m");
    Pool pool;
    ASSERT_TRUE(_topology.create_pool(request, &pool).ok());
    const auto left = pool.partitions(0).id();
    const auto right = pool.partitions(1).id();
    HeartbeatResponse response;
    ASSERT_TRUE(beat(_ms[0], {}, &response).ok());
    ASSERT_EQ(response.assignments_size(), 2);
    ASSERT_TRUE(beat(_ms[0], {{left, true}}, &response).ok());
    ASSERT_EQ(response.assignments_size(), 1);
    EXPECT_EQ(response.assignments(0).id(), right);

    _now += 4s;
    HeartbeatRequest duplicate;
    duplicate.set_cluster_id(_cluster_id);
    *duplicate.mutable_node() = _ms[0];
    duplicate.add_replicas()->set_partition_id(right);
    duplicate.add_replicas()->set_partition_id(right);
    EXPECT_EQ(_topology.heartbeat(duplicate, &response).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_TRUE(response.assignments().empty());
    EXPECT_EQ(beat(_ms[0], {{0, false}, {right, true}}, &response).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_TRUE(response.assignments().empty());
    auto snapshot = describe();
    EXPECT_EQ(snapshot.pools(0).partitions(0).leader(), _ms[0].endpoint());
    EXPECT_TRUE(snapshot.pools(0).partitions(1).active_peers().empty());

    _now += 1s;
    _topology.describe(&snapshot);
    ASSERT_EQ(snapshot.nodes_size(), 2);
    ASSERT_EQ(snapshot.pools_size(), 1);
    EXPECT_FALSE(snapshot.nodes(0).online());
    EXPECT_TRUE(snapshot.pools(0).partitions(0).leader().empty());
}

TEST_F(TopologyTest, FreshRootServerStartsEmptyAndRejectsOldHeartbeats) {
    bootstrap(3);
    CreatePoolRequest request;
    request.set_name("events");
    Pool pool;
    ASSERT_TRUE(_topology.create_pool(request, &pool).ok());

    Topology restarted(5s);
    GetClusterResponse cluster;
    restarted.describe(&cluster);
    EXPECT_TRUE(UUID::valid(cluster.cluster_id()));
    EXPECT_NE(cluster.cluster_id(), _cluster_id);
    EXPECT_FALSE(cluster.initialized());
    EXPECT_TRUE(cluster.nodes().empty());
    EXPECT_TRUE(cluster.pools().empty());
    EXPECT_EQ(restarted.get_pool("events", &pool).error_code(), PAIN_ERR_NOT_FOUND);

    HeartbeatRequest heartbeat;
    *heartbeat.mutable_node() = _cs;
    heartbeat.set_cluster_id(_cluster_id);
    HeartbeatResponse response;
    ASSERT_TRUE(restarted.register_node(_cs).ok());
    EXPECT_EQ(restarted.heartbeat(heartbeat, &response).error_code(), PAIN_ERR_STALE);
    restarted.describe(&cluster);
    EXPECT_FALSE(cluster.nodes(0).online());
    heartbeat.set_cluster_id(cluster.cluster_id());
    EXPECT_TRUE(restarted.heartbeat(heartbeat, &response).ok());
}

TEST_F(TopologyTest, HeartbeatRejoinsOnlyWhenTheClusterIdentityIsStale) {
    struct Host : common::ReplicaHost {
        void assign(const proto::Partition&) override {}
        void report(HeartbeatRequest*) const override {}
        void stop() override {
            ++stops;
        }
        int stops = 0;
    } host;
    YamaServiceImpl rs(_topology);
    brpc::Server server;
    ASSERT_EQ(server.AddService(&rs, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_TRUE(common::start_server(server, "127.0.0.1:0", -1).ok());
    SCOPE_EXIT {
        server.Stop(0);
        server.Join();
    };
    common::Heartbeat heartbeat;
    ASSERT_EQ(heartbeat._channel.Init(server.listen_address(), nullptr), 0);
    heartbeat._replicas = &host;
    heartbeat._node = node(MS, FIRST_MS_PORT);
    heartbeat._cluster_id = _cluster_id;
    EXPECT_EQ(heartbeat.send().error_code(), PAIN_ERR_PERMISSION_DENIED);
    EXPECT_EQ(host.stops, 0);
    EXPECT_EQ(heartbeat._cluster_id, _cluster_id);

    ASSERT_TRUE(_topology.register_node(heartbeat._node).ok());
    ASSERT_TRUE(heartbeat.send().ok());
    heartbeat._cluster_id = "previous-cluster";
    EXPECT_EQ(heartbeat.send().error_code(), PAIN_ERR_STALE);
    EXPECT_FALSE(heartbeat._joined.load());
    EXPECT_TRUE(heartbeat._cluster_id.empty());
    EXPECT_EQ(host.stops, 1);
    EXPECT_TRUE(heartbeat.send().ok());
    EXPECT_EQ(heartbeat._cluster_id, _cluster_id);
    EXPECT_TRUE(heartbeat._joined.load());
    EXPECT_EQ(host.stops, 1);
}

TEST_F(TopologyTest, DefaultBoundariesAndBalancedPlacement) {
    bootstrap(4);
    CreatePoolRequest request;
    request.set_name("streams");
    Pool pool;
    ASSERT_TRUE(_topology.create_pool(request, &pool).ok());
    EXPECT_FALSE(pool.ready());
    ASSERT_EQ(pool.partitions_size(), 12);
    EXPECT_EQ(pool.replica_count(), 3);
    std::vector<std::string> keys{"", "/3", "/6", "/9", "/c", "/f", "/i", "/l", "/o", "/r", "/u", "/x", ""};
    std::map<std::string, int> load;
    std::set<std::string> groups;
    for (int i = 0; i < pool.partitions_size(); ++i) {
        const auto& part = pool.partitions(i);
        EXPECT_EQ(part.start_key(), keys[i]);
        EXPECT_EQ(part.end_key(), keys[i + 1]);
        EXPECT_TRUE(groups.insert(part.group()).second);
        EXPECT_EQ(part.peers_size(), 3);
        EXPECT_EQ(std::set<std::string>(part.peers().begin(), part.peers().end()).size(), 3);
        for (const auto& peer : part.peers()) {
            ++load[peer];
        }
        EXPECT_EQ(common::locate_partition(pool, keys[i] + "/0"), &part);
        EXPECT_EQ(common::locate_partition(pool, keys[i]), &part);
    }
    EXPECT_EQ(common::locate_partition(pool, "/中文"), &pool.partitions(11));
    EXPECT_EQ(load.size(), 4);
    for (const auto& ms : _ms) {
        EXPECT_EQ(load.at(ms.endpoint()), 9);
    }
    Pool retry;
    ASSERT_TRUE(_topology.create_pool(request, &retry).ok());
    EXPECT_EQ(pool.SerializeAsString(), retry.SerializeAsString());
    request.set_replica_count(1);
    EXPECT_EQ(_topology.create_pool(request, &retry).error_code(), PAIN_ERR_ALREADY_EXISTS);
    request.set_name("another");
    ASSERT_TRUE(_topology.create_pool(request, &retry).ok());
    EXPECT_NE(pool.id(), retry.id());
    EXPECT_GT(retry.partitions(0).id(), pool.partitions(11).id());
}

TEST_F(TopologyTest, ConcurrentCreatePublishesOnePlan) {
    bootstrap(3);
    CreatePoolRequest request;
    request.set_name("events");
    std::vector<std::future<Pool>> results;
    constexpr int clients = 8;
    for (int i = 0; i < clients; ++i) {
        results.push_back(std::async(std::launch::async, [&] {
            Pool pool;
            EXPECT_TRUE(_topology.create_pool(request, &pool).ok());
            return pool;
        }));
    }
    auto first = results.front().get();
    ASSERT_EQ(first.partitions_size(), 12);
    for (size_t i = 1; i < results.size(); ++i) {
        EXPECT_EQ(results[i].get().SerializeAsString(), first.SerializeAsString());
    }
    EXPECT_EQ(describe().pools_size(), 1);
    EXPECT_EQ(describe().pools(0).SerializeAsString(), first.SerializeAsString());
}

TEST_F(TopologyTest, NewMembersReceiveOnlyTheirAssignmentsAcrossPools) {
    bootstrap(3);
    CreatePoolRequest request;
    request.set_name("first");
    Pool first;
    ASSERT_TRUE(_topology.create_pool(request, &first).ok());

    auto added = node(MS, FIRST_MS_PORT + static_cast<int>(_ms.size()));
    ASSERT_TRUE(_topology.register_node(added).ok());
    HeartbeatResponse pending;
    ASSERT_TRUE(beat(added, {}, &pending).ok());
    EXPECT_TRUE(pending.assignments().empty());
    // The new MS has zero replicas, so it is preferred for the next pool.
    request.set_name("second");
    request.set_replica_count(1);
    request.add_split_keys("/m");
    Pool second;
    ASSERT_TRUE(_topology.create_pool(request, &second).ok());
    for (const auto& part : second.partitions()) {
        ASSERT_EQ(part.peers_size(), 1);
        EXPECT_EQ(part.peers(0), added.endpoint());
    }
    ASSERT_TRUE(beat(added, {}, &pending).ok());
    ASSERT_EQ(pending.assignments_size(), second.partitions_size());
    EXPECT_EQ(pending.assignments(0).group(), second.partitions(0).group());
    HeartbeatResponse existing;
    ASSERT_TRUE(beat(_ms.front(), {}, &existing).ok());
    ASSERT_EQ(existing.assignments_size(), first.partitions_size());
    EXPECT_EQ(existing.assignments(0).group(), first.partitions(0).group());
    EXPECT_EQ(beat(added, {{first.partitions(0).id(), true}}).error_code(), PAIN_ERR_INVALID_ARGUMENT);
}

TEST_F(TopologyTest, CustomRangesAndInvalidRequests) {
    bootstrap(3);
    CreatePoolRequest request;
    Pool pool;
    EXPECT_EQ(_topology.create_pool(request, &pool).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    request.set_name("bad/path");
    EXPECT_EQ(_topology.create_pool(request, &pool).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    request.set_name("logs");
    request.set_replica_count(0);
    EXPECT_EQ(_topology.create_pool(request, &pool).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    request.clear_replica_count();
    for (const auto& key : {"", "relative", "/", "/a", "/b", "/z//", "/z/./x", "/z/../x"}) {
        request.clear_split_keys();
        request.add_split_keys("/b");
        request.add_split_keys(key);
        EXPECT_EQ(_topology.create_pool(request, &pool).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    }
    EXPECT_TRUE(describe().pools().empty());
    request.clear_split_keys();
    request.add_split_keys("/db/t100/");
    request.add_split_keys("/db/t200/");
    ASSERT_TRUE(_topology.create_pool(request, &pool).ok());
    ASSERT_EQ(pool.partitions_size(), 3);
    EXPECT_EQ(common::locate_partition(pool, "/db/t099/data"), &pool.partitions(0));
    EXPECT_EQ(common::locate_partition(pool, "/db/t100/wal"), &pool.partitions(1));
    EXPECT_EQ(common::locate_partition(pool, "/db/t200/data"), &pool.partitions(2));
    request.set_split_keys(1, "/db/t300/");
    EXPECT_EQ(_topology.create_pool(request, &pool).error_code(), PAIN_ERR_ALREADY_EXISTS);
}

TEST_F(TopologyTest, ReconcileMissingReplicasAfterTimeout) {
    bootstrap(3);
    CreatePoolRequest request;
    request.set_name("events");
    request.add_split_keys("/m");
    Pool pool;
    ASSERT_TRUE(_topology.create_pool(request, &pool).ok());
    const auto original = pool;
    const auto left = pool.partitions(0).id();
    const auto right = pool.partitions(1).id();
    HeartbeatResponse cs_response;
    ASSERT_TRUE(beat(_cs, {}, &cs_response).ok());
    EXPECT_TRUE(cs_response.assignments().empty());
    HeartbeatResponse missing;
    ASSERT_TRUE(beat(_ms[0], {{left, true}}, &missing).ok());
    ASSERT_EQ(missing.assignments_size(), 1);
    EXPECT_EQ(missing.assignments(0).id(), right);
    EXPECT_EQ(beat(_ms[0], {{0, false}}).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    ASSERT_TRUE(beat(_ms[1], {{left, false}, {right, true}}).ok());
    ASSERT_TRUE(_topology.get_pool("events", &pool).ok());
    EXPECT_FALSE(pool.ready());
    EXPECT_EQ(pool.partitions(0).leader(), _ms[0].endpoint());
    EXPECT_TRUE(pool.partitions(1).leader().empty());
    ASSERT_TRUE(beat(_ms[2], {{left, false}, {right, false}}).ok());
    ASSERT_TRUE(_topology.get_pool("events", &pool).ok());
    EXPECT_TRUE(pool.ready());
    EXPECT_EQ(pool.partitions(1).active_peers_size(), 2);
    ASSERT_TRUE(beat(_ms[2], {{left, true}, {right, false}}).ok());
    ASSERT_TRUE(_topology.get_pool("events", &pool).ok());
    EXPECT_FALSE(pool.ready());
    EXPECT_TRUE(pool.partitions(0).leader().empty());
    _now += 5s;
    EXPECT_EQ(_topology.create_pool(request, &pool).error_code(), 0);
    EXPECT_FALSE(pool.ready());
    EXPECT_EQ(pool.SerializeAsString(), original.SerializeAsString());

    auto cluster = describe();
    EXPECT_EQ(cluster.cluster_id(), _cluster_id);
    EXPECT_TRUE(cluster.initialized());
    ASSERT_EQ(cluster.nodes_size(), 4);
    for (const auto& member : cluster.nodes()) {
        EXPECT_FALSE(member.online());
        EXPECT_GT(member.last_heartbeat_ms(), 0);
    }
    ASSERT_EQ(cluster.pools_size(), 1);
    EXPECT_EQ(cluster.pools(0).SerializeAsString(), original.SerializeAsString());
    HeartbeatResponse assignments;
    ASSERT_TRUE(beat(_ms[0], {}, &assignments).ok());
    EXPECT_EQ(assignments.assignments_size(), 2);
    ASSERT_TRUE(beat(_ms[0], {{left, true}, {right, true}}).ok());
    ASSERT_TRUE(beat(_ms[1], {{left, false}, {right, false}}).ok());
    ASSERT_TRUE(_topology.get_pool("events", &pool).ok());
    EXPECT_TRUE(pool.ready());
    EXPECT_EQ(describe().nodes(0).leader_count(), 2);
}

TEST_F(TopologyTest, OfflineAndUnassignedNodesCannotHostReplicas) {
    bootstrap(4);
    _now += 5s;
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(beat(_ms[i]).ok());
    }
    CreatePoolRequest request;
    request.set_name("samples");
    Pool pool;
    EXPECT_EQ(_topology.create_pool(request, &pool).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    ASSERT_TRUE(beat(_ms[2]).ok());
    ASSERT_TRUE(_topology.create_pool(request, &pool).ok());
    for (const auto& part : pool.partitions()) {
        EXPECT_EQ(std::ranges::count(part.peers(), _ms[3].endpoint()), 0);
    }
    EXPECT_EQ(beat(_ms[3], {{pool.partitions(0).id(), true}}).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    HeartbeatResponse assignments;
    ASSERT_TRUE(beat(_ms[3], {}, &assignments).ok());
    EXPECT_TRUE(assignments.assignments().empty());
}

} // namespace
} // namespace pain::yama
