#include <gtest/gtest.h>
#include <pain/base/path.h>
#include <pain/base/uuid.h>
#include <filesystem>
#include <future>
#include <set>
#include "asura/topology.h"
#include "common/cluster/identity.h"
#include "common/cluster/range.h"
#include "common/rocksdb_store.h"

namespace pain::asura {
namespace {
using namespace std::chrono_literals;
using namespace proto::asura;

constexpr int FIRST_MS_PORT = 8001;
constexpr int CS_PORT = 8101;

class TopologyTest : public testing::Test {
protected:
    void SetUp() override {
        make_temp_dir_or_die(&_dir);
        open();
        _id = describe().cluster_id();
        ASSERT_TRUE(UUID::valid(_id));
    }

    void TearDown() override {
        _topology.reset();
        std::filesystem::remove_all(_dir);
    }

    void open() {
        _topology.reset();
        common::RocksdbStorePtr store;
        auto status =
            common::RocksdbStore::open((_dir + "/catalog").c_str(), &store, common::RocksdbStore::Durability::kSyncWal);
        ASSERT_TRUE(status.ok()) << status;
        _topology = std::make_unique<Topology>(store, 5s, [this] {
            return _now;
        });
        ASSERT_TRUE(_topology->load().ok());
    }

    GetClusterResponse describe() {
        GetClusterResponse result;
        _topology->describe(&result);
        return result;
    }

    Identity identity(Role role, int port) {
        Identity member;
        auto status = cluster::provision(
            fmt::format("{}/{}.pb", _dir, port), _id, role, fmt::format("127.0.0.1:{}", port), &member);
        EXPECT_TRUE(status.ok()) << status;
        return member;
    }

    Status
    beat(const Identity& member, const std::map<uint32_t, bool>& reports = {}, HeartbeatResponse* response = nullptr) {
        HeartbeatRequest request;
        *request.mutable_identity() = member;
        for (const auto& [id, leader] : reports) {
            auto* report = request.add_replicas();
            report->set_partition_id(id);
            report->set_leader(leader);
        }
        HeartbeatResponse ignored;
        return _topology->heartbeat(request, response != nullptr ? response : &ignored);
    }

    void bootstrap(int count) {
        for (int i = 0; i < count; ++i) {
            auto ms = identity(MS, FIRST_MS_PORT + i);
            ASSERT_TRUE(_topology->register_node(ms).ok());
            ASSERT_TRUE(beat(ms).ok());
            _ms.push_back(ms);
        }
        _cs = identity(CS, CS_PORT);
        ASSERT_TRUE(_topology->register_node(_cs).ok());
        ASSERT_TRUE(beat(_cs).ok());
        ASSERT_TRUE(_topology->initialize(_id).ok());
    }

    std::string _dir = "/tmp/pain_asura_XXXXXX";
    std::unique_ptr<Topology> _topology;
    Topology::Clock::time_point _now;
    std::string _id;
    std::vector<Identity> _ms;
    Identity _cs;
};

TEST_F(TopologyTest, HeartbeatCannotEnrollOrChangeIdentity) {
    auto cs = identity(CS, CS_PORT);
    EXPECT_EQ(beat(cs).error_code(), EACCES);
    EXPECT_TRUE(describe().nodes().empty());
    ASSERT_TRUE(_topology->register_node(cs).ok());
    ASSERT_TRUE(_topology->register_node(identity(CS, CS_PORT)).ok());
    ASSERT_EQ(describe().nodes_size(), 1);
    auto wrong = cs;
    wrong.set_token(std::string(cluster::kTokenBytes, 'x'));
    EXPECT_EQ(beat(wrong).error_code(), EACCES);
    EXPECT_EQ(_topology->register_node(wrong).error_code(), EEXIST);
    wrong = cs;
    wrong.mutable_node()->set_role(MS);
    EXPECT_EQ(beat(wrong).error_code(), EACCES);
    EXPECT_EQ(_topology->register_node(wrong).error_code(), EEXIST);
    wrong = cs;
    wrong.mutable_node()->set_endpoint("127.0.0.1:8201");
    EXPECT_EQ(beat(wrong).error_code(), EACCES);
    EXPECT_EQ(_topology->register_node(wrong).error_code(), EEXIST);
    wrong = cs;
    wrong.mutable_node()->set_id(UUID::generate().str());
    EXPECT_EQ(_topology->register_node(wrong).error_code(), EEXIST);
    wrong = cs;
    wrong.set_cluster_id(UUID::generate().str());
    EXPECT_EQ(_topology->register_node(wrong).error_code(), EACCES);
    EXPECT_EQ(beat(wrong).error_code(), EACCES);
    EXPECT_EQ(beat(cs, {{1, true}}).error_code(), EINVAL);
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
    EXPECT_EQ(_topology->create_pool(request, &result).error_code(), EAGAIN);
    EXPECT_EQ(_topology->initialize(_id).error_code(), EAGAIN);
    auto ms = identity(MS, FIRST_MS_PORT);
    ASSERT_TRUE(_topology->register_node(ms).ok());
    ASSERT_TRUE(beat(ms).ok());
    EXPECT_EQ(_topology->initialize(_id).error_code(), EAGAIN);
    auto cs = identity(CS, CS_PORT);
    ASSERT_TRUE(_topology->register_node(cs).ok());
    EXPECT_EQ(_topology->initialize(_id).error_code(), EAGAIN);
    ASSERT_TRUE(beat(cs).ok());
    EXPECT_EQ(_topology->initialize("wrong").error_code(), EACCES);
    EXPECT_EQ(_topology->create_pool(request, &result).error_code(), EAGAIN);
    ASSERT_TRUE(_topology->initialize(_id).ok());
    ASSERT_TRUE(_topology->initialize(_id).ok());
    auto cluster = describe();
    EXPECT_TRUE(cluster.initialized());
    EXPECT_TRUE(cluster.pools().empty());
    EXPECT_EQ(_topology->get_pool("default", &result).error_code(), ENOENT);
    EXPECT_EQ(_topology->create_pool(request, &result).error_code(), ENOSPC);
    EXPECT_TRUE(describe().pools().empty());
}

TEST_F(TopologyTest, DefaultBoundariesAndBalancedPlacement) {
    bootstrap(4);
    CreatePoolRequest request;
    request.set_name("streams");
    Pool pool;
    ASSERT_TRUE(_topology->create_pool(request, &pool).ok());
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
        EXPECT_EQ(cluster::locate(pool, keys[i] + "/0"), &part);
        EXPECT_EQ(cluster::locate(pool, keys[i]), &part);
    }
    EXPECT_EQ(cluster::locate(pool, "/中文"), &pool.partitions(11));
    EXPECT_EQ(load.size(), 4);
    for (const auto& ms : _ms) {
        EXPECT_EQ(load.at(ms.node().endpoint()), 9);
    }
    Pool retry;
    ASSERT_TRUE(_topology->create_pool(request, &retry).ok());
    EXPECT_EQ(pool.SerializeAsString(), retry.SerializeAsString());
    request.set_replica_count(1);
    EXPECT_EQ(_topology->create_pool(request, &retry).error_code(), EEXIST);
    request.set_name("another");
    ASSERT_TRUE(_topology->create_pool(request, &retry).ok());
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
            EXPECT_TRUE(_topology->create_pool(request, &pool).ok());
            return pool;
        }));
    }
    auto first = results.front().get();
    ASSERT_EQ(first.partitions_size(), 12);
    for (size_t i = 1; i < results.size(); ++i) {
        EXPECT_EQ(results[i].get().SerializeAsString(), first.SerializeAsString());
    }
    EXPECT_EQ(describe().pools_size(), 1);
    open();
    EXPECT_EQ(describe().pools(0).SerializeAsString(), first.SerializeAsString());
}

TEST_F(TopologyTest, NewMembersReceiveOnlyTheirAssignmentsAcrossPools) {
    bootstrap(3);
    CreatePoolRequest request;
    request.set_name("first");
    Pool first;
    ASSERT_TRUE(_topology->create_pool(request, &first).ok());

    auto added = identity(MS, FIRST_MS_PORT + static_cast<int>(_ms.size()));
    ASSERT_TRUE(_topology->register_node(added).ok());
    HeartbeatResponse pending;
    ASSERT_TRUE(beat(added, {}, &pending).ok());
    EXPECT_TRUE(pending.assignments().empty());
    // The new MS has zero replicas, so it is preferred for the next pool.
    request.set_name("second");
    request.set_replica_count(1);
    request.add_split_keys("/m");
    Pool second;
    ASSERT_TRUE(_topology->create_pool(request, &second).ok());
    for (const auto& part : second.partitions()) {
        ASSERT_EQ(part.peers_size(), 1);
        EXPECT_EQ(part.peers(0), added.node().endpoint());
    }
    open();
    ASSERT_TRUE(beat(added, {}, &pending).ok());
    ASSERT_EQ(pending.assignments_size(), second.partitions_size());
    EXPECT_EQ(pending.assignments(0).group(), second.partitions(0).group());
    HeartbeatResponse existing;
    ASSERT_TRUE(beat(_ms.front(), {}, &existing).ok());
    ASSERT_EQ(existing.assignments_size(), first.partitions_size());
    EXPECT_EQ(existing.assignments(0).group(), first.partitions(0).group());
    EXPECT_EQ(beat(added, {{first.partitions(0).id(), true}}).error_code(), EINVAL);
}

TEST_F(TopologyTest, CustomRangesAndInvalidRequests) {
    bootstrap(3);
    CreatePoolRequest request;
    Pool pool;
    EXPECT_EQ(_topology->create_pool(request, &pool).error_code(), EINVAL);
    request.set_name("bad/path");
    EXPECT_EQ(_topology->create_pool(request, &pool).error_code(), EINVAL);
    request.set_name("logs");
    request.set_replica_count(0);
    EXPECT_EQ(_topology->create_pool(request, &pool).error_code(), EINVAL);
    request.clear_replica_count();
    for (const auto& key : {"", "relative", "/", "/a", "/b"}) {
        request.clear_split_keys();
        request.add_split_keys("/b");
        request.add_split_keys(key);
        EXPECT_EQ(_topology->create_pool(request, &pool).error_code(), EINVAL);
    }
    EXPECT_TRUE(describe().pools().empty());
    request.clear_split_keys();
    request.add_split_keys("/db/t100/");
    request.add_split_keys("/db/t200/");
    ASSERT_TRUE(_topology->create_pool(request, &pool).ok());
    ASSERT_EQ(pool.partitions_size(), 3);
    EXPECT_EQ(cluster::locate(pool, "/db/t099/data"), &pool.partitions(0));
    EXPECT_EQ(cluster::locate(pool, "/db/t100/wal"), &pool.partitions(1));
    EXPECT_EQ(cluster::locate(pool, "/db/t200/data"), &pool.partitions(2));
    request.set_split_keys(1, "/db/t300/");
    EXPECT_EQ(_topology->create_pool(request, &pool).error_code(), EEXIST);
}

TEST_F(TopologyTest, ReconcileMissingReplicasAndRecoverAfterRestart) {
    bootstrap(3);
    CreatePoolRequest request;
    request.set_name("events");
    request.add_split_keys("/m");
    Pool pool;
    ASSERT_TRUE(_topology->create_pool(request, &pool).ok());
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
    EXPECT_EQ(beat(_ms[0], {{0, false}}).error_code(), EINVAL);
    ASSERT_TRUE(beat(_ms[1], {{left, false}, {right, true}}).ok());
    ASSERT_TRUE(_topology->get_pool("events", &pool).ok());
    EXPECT_FALSE(pool.ready());
    EXPECT_EQ(pool.partitions(0).leader(), _ms[0].node().endpoint());
    EXPECT_TRUE(pool.partitions(1).leader().empty());
    ASSERT_TRUE(beat(_ms[2], {{left, false}, {right, false}}).ok());
    ASSERT_TRUE(_topology->get_pool("events", &pool).ok());
    EXPECT_TRUE(pool.ready());
    EXPECT_EQ(pool.partitions(1).active_peers_size(), 2);
    ASSERT_TRUE(beat(_ms[2], {{left, true}, {right, false}}).ok());
    ASSERT_TRUE(_topology->get_pool("events", &pool).ok());
    EXPECT_FALSE(pool.ready());
    EXPECT_TRUE(pool.partitions(0).leader().empty());
    _now += 5s;
    EXPECT_EQ(_topology->create_pool(request, &pool).error_code(), 0);
    EXPECT_FALSE(pool.ready());
    EXPECT_EQ(pool.SerializeAsString(), original.SerializeAsString());

    open();
    auto cluster = describe();
    EXPECT_EQ(cluster.cluster_id(), _id);
    EXPECT_TRUE(cluster.initialized());
    ASSERT_EQ(cluster.nodes_size(), 4);
    for (const auto& member : cluster.nodes()) {
        EXPECT_FALSE(member.online());
        EXPECT_EQ(member.last_heartbeat_ms(), 0);
    }
    ASSERT_EQ(cluster.pools_size(), 1);
    EXPECT_EQ(cluster.pools(0).SerializeAsString(), original.SerializeAsString());
    HeartbeatResponse assignments;
    ASSERT_TRUE(beat(_ms[0], {}, &assignments).ok());
    EXPECT_EQ(assignments.assignments_size(), 2);
    ASSERT_TRUE(beat(_ms[0], {{left, true}, {right, true}}).ok());
    ASSERT_TRUE(beat(_ms[1], {{left, false}, {right, false}}).ok());
    ASSERT_TRUE(_topology->get_pool("events", &pool).ok());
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
    EXPECT_EQ(_topology->create_pool(request, &pool).error_code(), ENOSPC);
    ASSERT_TRUE(beat(_ms[2]).ok());
    ASSERT_TRUE(_topology->create_pool(request, &pool).ok());
    for (const auto& part : pool.partitions()) {
        EXPECT_EQ(std::ranges::count(part.peers(), _ms[3].node().endpoint()), 0);
    }
    EXPECT_EQ(beat(_ms[3], {{pool.partitions(0).id(), true}}).error_code(), EINVAL);
    HeartbeatResponse assignments;
    ASSERT_TRUE(beat(_ms[3], {}, &assignments).ok());
    EXPECT_TRUE(assignments.assignments().empty());
}

} // namespace
} // namespace pain::asura
