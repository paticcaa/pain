#include <brpc/closure_guard.h>
#include <butil/files/scoped_temp_dir.h>
#include <gtest/gtest.h>
#include <pain/base/scope_exit.h>
#include <pain/pain.h>
#include <pain/proto/asura.pb.h>
#include <atomic>
#include <future>
#include <set>
#include <thread>
#include <vector>
#include <fmt/format.h>
#include "common/cluster/range.h"
#include "common/cluster/server.h"
#include "common/object_id_util.h"
#include "common/rocksdb_store.h"
#include "yama/heartbeat.h"
#include "yama/topology.h"
#include "yama/yama.h"
#include "yama/yama_service_impl.h"

namespace pain::yama {
namespace {
using namespace std::chrono_literals;
using namespace proto::yama;
using proto::asura::AssignReplicasRequest;
using proto::yama::Pool;

constexpr int kFirstAsuraPort = 8001;
constexpr int kOniPort = 8101;
constexpr auto kHeartbeatTimeout = 5s;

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

    static proto::oni::HeartbeatResponse oni_report(const Node& oni) {
        proto::oni::HeartbeatResponse report;
        report.set_cluster_id(kClusterId);
        report.set_oni_id(oni.id());
        return report;
    }

    static proto::asura::HeartbeatResponse asura_report(const Node& asura) {
        proto::asura::HeartbeatResponse report;
        report.set_cluster_id(kClusterId);
        report.set_asura_id(asura.id());
        return report;
    }

    Status
    beat(const Node& member, const std::map<uint32_t, bool>& reports = {}, AssignReplicasRequest* missing = nullptr) {
        if (member.role() == ROLE_ONI) {
            return _topology.observe(member.endpoint(), oni_report(member));
        }
        auto response = asura_report(member);
        for (const auto& [id, leader] : reports) {
            auto* report = response.add_replicas();
            report->set_pool_id(1);
            report->set_partition_id(id);
            report->set_leader(leader);
        }
        AssignReplicasRequest ignored;
        return _topology.observe(member.endpoint(), response, missing != nullptr ? missing : &ignored);
    }

    void bootstrap(int count, int first_asura_port = kFirstAsuraPort) {
        for (int i = 0; i < count; ++i) {
            auto asura = node(ROLE_ASURA, first_asura_port + i);
            ASSERT_TRUE(_topology.register_node(asura, &asura).ok());
            ASSERT_TRUE(beat(asura).ok());
            _asuras.push_back(asura);
        }
        _oni = node(ROLE_ONI, kOniPort);
        ASSERT_TRUE(_topology.register_node(_oni, &_oni).ok());
        ASSERT_TRUE(beat(_oni).ok());
        ASSERT_TRUE(_topology.initialize().ok());
    }

    static Catalog empty_catalog() {
        return CatalogStore(kClusterId).initial_catalog();
    }

    static Status commit(const store::UpdateCatalogRequest&) {
        return Status::OK();
    }

    Topology::Clock::time_point _now;
    std::vector<MemberEvent> _events;
    MemberEventSink _record = [this](const MemberEvent& event) {
        _events.push_back(event);
    };
    std::shared_ptr<Topology> _leader =
        std::make_shared<Topology>(empty_catalog(), commit, kHeartbeatTimeout, std::ref(_record), [this] {
            return _now;
        });
    Topology& _topology = *_leader;
    static constexpr uint32_t kClusterId = 1;
    std::vector<Node> _asuras;
    Node _oni;
};

TEST_F(TopologyTest, OnlyHeartbeatTransitionsEmitEvents) {
    auto oni = node(ROLE_ONI, kOniPort);
    ASSERT_TRUE(_topology.register_node(oni, &oni).ok());
    _now += 10s;
    _topology.check_heartbeats();
    constexpr int kRenewals = 100;
    for (int i = 0; i < kRenewals; ++i) {
        ASSERT_TRUE(beat(oni).ok());
        _now += kHeartbeatTimeout - 1ms;
        _topology.check_heartbeats();
    }
    _now += 1ms;
    EXPECT_FALSE(describe().nodes(0).online());
    EXPECT_TRUE(_events.empty());
    _topology.check_heartbeats();
    ASSERT_EQ(_events.size(), 1);
    EXPECT_FALSE(_events.front().online);
    EXPECT_EQ(_events.front().role, ROLE_ONI);
    EXPECT_EQ(_events.front().node_id, oni.id());
    EXPECT_EQ(_events.front().endpoint, oni.endpoint());

    // Neither an invalid report nor rebuilding catalog indexes resets the timeout.
    auto invalid = oni_report(oni);
    invalid.add_disks();
    EXPECT_EQ(_topology.observe(oni.endpoint(), invalid).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    ASSERT_TRUE(_topology.register_node(node(ROLE_ASURA, kFirstAsuraPort)).ok());
    _now += 30s;
    _topology.check_heartbeats();
    EXPECT_EQ(_events.size(), 1);
    ASSERT_TRUE(beat(oni).ok());
    ASSERT_TRUE(beat(oni).ok());
    ASSERT_EQ(_events.size(), 2);
    EXPECT_TRUE(_events.back().online);
}

TEST_F(TopologyTest, AHeartbeatAtExpiryCannotHideTheTimeout) {
    auto asura = node(ROLE_ASURA, kFirstAsuraPort);
    ASSERT_TRUE(_topology.register_node(asura, &asura).ok());
    ASSERT_TRUE(beat(asura).ok());
    _now += kHeartbeatTimeout;
    ASSERT_TRUE(beat(asura).ok());
    _topology.check_heartbeats();
    ASSERT_EQ(_events.size(), 2);
    EXPECT_EQ(_events.front().role, ROLE_ASURA);
    EXPECT_FALSE(_events.front().online);
    EXPECT_TRUE(_events.back().online);
}

TEST_F(TopologyTest, SlowTimeoutDeliveryDoesNotBlockTopologyOrReorderRecovery) {
    auto asura = node(ROLE_ASURA, kFirstAsuraPort);
    ASSERT_TRUE(_topology.register_node(asura, &asura).ok());
    ASSERT_TRUE(beat(asura).ok());
    _now += kHeartbeatTimeout;
    std::promise<void> started;
    std::promise<void> resume;
    _record = [&](const MemberEvent& event) {
        if (!event.online) {
            started.set_value();
            EXPECT_EQ(resume.get_future().wait_for(5s), std::future_status::ready);
        }
        _events.push_back(event);
    };
    std::jthread scan([this] {
        _topology.check_heartbeats();
    });
    ASSERT_EQ(started.get_future().wait_for(5s), std::future_status::ready);
    std::jthread recovery([&] {
        EXPECT_TRUE(beat(asura).ok());
    });
    const auto deadline = Topology::Clock::now() + 5s;
    while (!describe().nodes(0).online() && Topology::Clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_TRUE(describe().nodes(0).online());
    const auto before_delivery = std::chrono::system_clock::now();
    resume.set_value();
    scan.join();
    recovery.join();
    ASSERT_EQ(_events.size(), 2);
    EXPECT_FALSE(_events.front().online);
    EXPECT_TRUE(_events.back().online);
    EXPECT_LE(_events.back().detected_at, before_delivery);
}

TEST_F(TopologyTest, RegisterByRoleAndEndpointBeforeHeartbeat) {
    auto oni = node(ROLE_ONI, kOniPort);
    EXPECT_EQ(beat(oni).error_code(), PAIN_ERR_STALE);
    EXPECT_TRUE(describe().nodes().empty());
    EXPECT_EQ(_topology.register_node(node(ROLE_UNKNOWN, kOniPort)).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    for (const auto* endpoint : {"", "0.0.0.0:8101", "127.0.0.1:0", "not-an-address"}) {
        auto invalid = oni;
        invalid.set_endpoint(endpoint);
        EXPECT_EQ(_topology.register_node(invalid).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    }
    ASSERT_TRUE(_topology.register_node(oni, &oni).ok());
    ASSERT_TRUE(_topology.register_node(oni, &oni).ok());
    ASSERT_EQ(describe().nodes_size(), 1);
    EXPECT_EQ(_topology.register_node(node(ROLE_ASURA, kOniPort)).error_code(), PAIN_ERR_ALREADY_EXISTS);
    EXPECT_EQ(beat(node(ROLE_ASURA, kOniPort)).error_code(), PAIN_ERR_STALE);
    EXPECT_EQ(beat(node(ROLE_ONI, kOniPort + 1)).error_code(), PAIN_ERR_STALE);
    auto wrong = oni_report(oni);
    wrong.set_cluster_id(kClusterId + 1);
    EXPECT_EQ(_topology.observe(oni.endpoint(), wrong).error_code(), PAIN_ERR_STALE);
    EXPECT_FALSE(describe().nodes(0).online());
    ASSERT_TRUE(beat(oni).ok());
    EXPECT_TRUE(describe().nodes(0).online());
    _now += 5s;
    EXPECT_FALSE(describe().nodes(0).online());
    ASSERT_TRUE(beat(oni).ok());
    EXPECT_TRUE(describe().nodes(0).online());
}

TEST_F(TopologyTest, ServersOnOneHostShareItsLocation) {
    auto oni = node(ROLE_ONI, kOniPort);
    oni.set_region("east");
    oni.set_zone("a");
    EXPECT_EQ(_topology.register_node(oni).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    oni.set_host("host01");
    ASSERT_TRUE(_topology.register_node(oni).ok());
    oni.set_endpoint(node(ROLE_ONI, kOniPort + 1).endpoint());
    oni.set_zone("b");
    EXPECT_EQ(_topology.register_node(oni).error_code(), PAIN_ERR_ALREADY_EXISTS);
    oni.set_zone("a");
    oni.set_region("west");
    EXPECT_EQ(_topology.register_node(oni).error_code(), PAIN_ERR_ALREADY_EXISTS);
    oni.set_region("east");
    ASSERT_TRUE(_topology.register_node(oni).ok());
}

TEST_F(TopologyTest, DiskBatchesAreAtomicAndScopedToOneOni) {
    auto oni = node(ROLE_ONI, kOniPort);
    oni.add_disks()->set_index(0);
    oni.add_disks()->set_index(UINT16_MAX + 1);
    EXPECT_EQ(_topology.register_node(oni).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_TRUE(describe().nodes().empty());
    oni.mutable_disks(1)->set_index(UINT16_MAX);
    ASSERT_TRUE(_topology.register_node(oni, &oni).ok());
    EXPECT_EQ(oni.id(), 1);
    ASSERT_TRUE(_topology.register_node(oni, &oni).ok());

    AddDiskRequest add;
    add.set_cluster_id(kClusterId);
    add.set_oni_id(oni.id());
    Node result;
    EXPECT_EQ(_topology.add_disk(add, &result).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    add.add_disks()->set_index(2);
    add.add_disks();
    EXPECT_EQ(_topology.add_disk(add, &result).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_EQ(describe().nodes(0).node().disks_size(), 2);
    add.mutable_disks(1)->set_index(0);
    ASSERT_TRUE(_topology.add_disk(add, &result).ok());
    ASSERT_EQ(result.disks_size(), 3);
    EXPECT_EQ(result.disks(0).index(), 0);
    EXPECT_EQ(result.disks(1).index(), 2);
    EXPECT_EQ(result.disks(2).index(), UINT16_MAX);
    add.set_oni_id(oni.id() + 1);
    EXPECT_EQ(_topology.add_disk(add, &result).error_code(), PAIN_ERR_NOT_FOUND);
}

TEST_F(TopologyTest, HeartbeatsCannotRegisterDisks) {
    auto oni = node(ROLE_ONI, kOniPort);
    oni.add_disks()->set_index(0);
    ASSERT_TRUE(_topology.register_node(oni, &oni).ok());
    auto report = oni_report(oni);
    report.add_disks()->set_index(0);
    report.add_disks()->set_index(1);
    EXPECT_EQ(_topology.observe(oni.endpoint(), report).error_code(), PAIN_ERR_NOT_FOUND);
    auto current = describe().nodes(0);
    EXPECT_TRUE(current.online());
    EXPECT_EQ(current.node().disks_size(), 1);
    ASSERT_EQ(current.reported_disks_size(), 1);
    EXPECT_EQ(current.reported_disks(0).index(), 0);

    _now += 5s;
    EXPECT_EQ(_topology.observe(oni.endpoint(), report).error_code(), PAIN_ERR_NOT_FOUND);
    ASSERT_EQ(_events.size(), 2);
    EXPECT_TRUE(_events.back().online);

    oni.add_disks()->set_index(1);
    ASSERT_TRUE(_topology.register_node(oni).ok());
    EXPECT_EQ(describe().nodes(0).reported_disks_size(), 1);
    ASSERT_TRUE(_topology.observe(oni.endpoint(), report).ok());
    EXPECT_EQ(describe().nodes(0).reported_disks_size(), 2);
    _now += 5s;
    EXPECT_TRUE(describe().nodes(0).reported_disks().empty());
    EXPECT_EQ(describe().nodes(0).node().disks_size(), 2);
}

TEST_F(TopologyTest, InitializeOnlyAfterAllMembersAreOnline) {
    CreatePoolRequest request;
    request.set_name("data");
    Pool result;
    EXPECT_EQ(_topology.create_pool(request, &result).error_code(), PAIN_ERR_UNAVAILABLE);
    EXPECT_EQ(_topology.initialize().error_code(), PAIN_ERR_UNAVAILABLE);
    auto asura = node(ROLE_ASURA, kFirstAsuraPort);
    ASSERT_TRUE(_topology.register_node(asura, &asura).ok());
    ASSERT_TRUE(beat(asura).ok());
    EXPECT_EQ(_topology.initialize().error_code(), PAIN_ERR_UNAVAILABLE);
    auto oni = node(ROLE_ONI, kOniPort);
    ASSERT_TRUE(_topology.register_node(oni, &oni).ok());
    EXPECT_EQ(_topology.initialize().error_code(), PAIN_ERR_UNAVAILABLE);
    ASSERT_TRUE(beat(oni).ok());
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
                      proto::asura::OpenFileResponse* response,
                      google::protobuf::Closure* done) override {
            brpc::ClosureGuard guard(done);
            partition_id = request->partition_id();
            pool_id = request->pool_id();
            if (reply_pool.load() == 0) {
                static_cast<brpc::Controller*>(controller)->SetFailed(PAIN_ERR_NOT_FOUND, "Missing path");
                return;
            }
            FileID id;
            ASSERT_TRUE(FileID::make(request->cluster_id(), reply_pool.load(), 1, 1, &id).ok());
            common::to_proto(id, response->mutable_file_info()->mutable_file_id());
        }
        std::atomic<uint32_t> reply_pool{0};
        std::atomic<uint32_t> partition_id{0};
        std::atomic<uint32_t> pool_id{0};
    } asura;
    YamaServiceImpl yama_service([this] {
        return _leader;
    });
    brpc::Server server;
    ASSERT_EQ(server.AddService(&yama_service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server.AddService(&asura, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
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

    // The single Asura instance can lead every assignment it receives from Yama.
    std::jthread reporter([this](std::stop_token stop) {
        auto heartbeat = asura_report(_asuras.front());
        while (!stop.stop_requested()) {
            AssignReplicasRequest response;
            ASSERT_TRUE(_topology.observe(_asuras.front().endpoint(), heartbeat, &response).ok());
            for (const auto& part : response.assignments()) {
                auto* report = heartbeat.add_replicas();
                report->set_pool_id(part.pool_id());
                report->set_partition_id(part.id());
                report->set_leader(true);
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
    EXPECT_EQ(logs->open("/m", {}, &stream).error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_EQ(asura.partition_id.load(), routes.partitions(1).id());
    EXPECT_EQ(asura.pool_id.load(), routes.id());
    EXPECT_EQ(opened->open("/m", {}, &stream).error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_EQ(asura.partition_id.load(), archive.partitions(0).id());
    EXPECT_EQ(asura.pool_id.load(), archive.id());

    asura.reply_pool = archive.id();
    EXPECT_EQ(logs->open("/m", {}, &stream).error_code(), PAIN_ERR_STALE);
    EXPECT_EQ(stream, nullptr);
    asura.reply_pool = routes.id();
    ASSERT_TRUE(logs->open("/m", {}, &stream).ok());
    std::unique_ptr<FileStream> handle(stream);
    auto id = handle->file_id();
    EXPECT_EQ(id.pool_id(), routes.id());
    // A file created in another partition keeps its ID after a range move.
    EXPECT_EQ(id.partition_id(), 1);
    EXPECT_NE(asura.partition_id.load(), id.partition_id());
    handle->close();
    EXPECT_EQ(handle->file_id(), id);

    // Neither successful SDK traffic nor repeated per-request failures are
    // membership changes, even as Yama receives fresh probe results.
    constexpr int kOpenAttempts = 256;
    for (int i = 0; i < kOpenAttempts; ++i) {
        asura.reply_pool = 0;
        ASSERT_EQ(logs->open("/m", {}, &stream).error_code(), PAIN_ERR_NOT_FOUND);
        asura.reply_pool = routes.id();
        ASSERT_TRUE(logs->open("/m", {}, &stream).ok());
        std::unique_ptr<FileStream> file(stream);
    }
    reporter.request_stop();
    reporter.join();
    EXPECT_TRUE(_events.empty());
}

TEST_F(TopologyTest, OnlyValidReportsRefreshReplicasAndDetermineMissingAssignments) {
    bootstrap(1);
    CreatePoolRequest request;
    request.set_name("events");
    request.set_replica_count(1);
    request.add_split_keys("/m");
    Pool pool;
    ASSERT_TRUE(_topology.create_pool(request, &pool).ok());
    const auto left = pool.partitions(0).id();
    const auto right = pool.partitions(1).id();
    AssignReplicasRequest response;
    ASSERT_TRUE(beat(_asuras[0], {}, &response).ok());
    ASSERT_EQ(response.assignments_size(), 2);
    ASSERT_TRUE(beat(_asuras[0], {{left, true}}, &response).ok());
    ASSERT_EQ(response.assignments_size(), 1);
    EXPECT_EQ(response.assignments(0).id(), right);

    _now += 4s;
    auto duplicate = asura_report(_asuras[0]);
    for (int i = 0; i < 2; ++i) {
        auto* report = duplicate.add_replicas();
        report->set_pool_id(pool.id());
        report->set_partition_id(right);
    }
    EXPECT_EQ(_topology.observe(_asuras[0].endpoint(), duplicate, &response).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_TRUE(response.assignments().empty());
    EXPECT_EQ(beat(_asuras[0], {{0, false}, {right, true}}, &response).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_TRUE(response.assignments().empty());
    auto snapshot = describe();
    EXPECT_EQ(snapshot.pools(0).partitions(0).leader(), _asuras[0].endpoint());
    EXPECT_TRUE(snapshot.pools(0).partitions(1).active_peers().empty());

    _now += 1s;
    _topology.describe(&snapshot);
    ASSERT_EQ(snapshot.nodes_size(), 2);
    ASSERT_EQ(snapshot.pools_size(), 1);
    EXPECT_FALSE(snapshot.nodes(0).online());
    EXPECT_TRUE(snapshot.pools(0).partitions(0).leader().empty());
}

TEST_F(TopologyTest, RecoverCatalogWithoutRevivingOldHeartbeats) {
    butil::ScopedTempDir directory;
    ASSERT_TRUE(directory.CreateUniqueTempDir());
    const auto& path = directory.path().value();
    auto asura = node(ROLE_ASURA, kFirstAsuraPort);
    auto oni = node(ROLE_ONI, kOniPort);
    proto::asura::HeartbeatResponse beat;
    CreatePoolRequest create;
    create.set_name("data");
    create.set_replica_count(1);
    Pool pool;
    common::RocksdbStorePtr db;
    ASSERT_TRUE(common::RocksdbStore::open(path.c_str(), &db).ok());
    int64_t index = 0;
    auto writer = [&](Yama& yama) {
        return [&](const store::UpdateCatalogRequest& change) {
            return yama.process(Yama::kOpVersion, &change, nullptr, ++index).status;
        };
    };
    {
        Yama yama(db, kClusterId);
        ASSERT_TRUE(yama.load().ok());
        Topology before(empty_catalog(), writer(yama), 5s);
        ASSERT_TRUE(before.register_node(asura, &asura).ok());
        oni.set_host("host01");
        oni.set_rack("rack01");
        oni.set_region("east");
        oni.set_zone("a");
        oni.add_disks()->set_index(0);
        ASSERT_TRUE(before.register_node(oni, &oni).ok());
        EXPECT_EQ(asura.id(), 1);
        EXPECT_EQ(oni.id(), 1);
        beat = asura_report(asura);
        AssignReplicasRequest reply;
        ASSERT_TRUE(before.observe(oni.endpoint(), oni_report(oni)).ok());
        ASSERT_TRUE(before.observe(asura.endpoint(), beat, &reply).ok());
        ASSERT_TRUE(before.initialize().ok());
        ASSERT_TRUE(before.create_pool(create, &pool).ok());
        auto* report = beat.add_replicas();
        report->set_partition_id(1);
        report->set_pool_id(pool.id());
        report->set_leader(true);
        ASSERT_TRUE(before.observe(asura.endpoint(), beat, &reply).ok());
    }
    db.reset();
    ASSERT_TRUE(common::RocksdbStore::open(path.c_str(), &db).ok());
    EXPECT_EQ(Yama(db, kClusterId + 1).load().error_code(), PAIN_ERR_FAILED_PRECONDITION);
    Yama yama(db, kClusterId);
    ASSERT_TRUE(yama.load().ok());
    Catalog recovered;
    ASSERT_TRUE(yama.read_catalog(&recovered).ok());
    Topology after(std::move(recovered), writer(yama), 5s, [](const MemberEvent&) {
        ADD_FAILURE() << "A new session has no previous heartbeats";
    });
    after.check_heartbeats();
    GetClusterResponse cluster;
    after.describe(&cluster);
    EXPECT_TRUE(cluster.initialized());
    EXPECT_EQ(cluster.cluster_id(), kClusterId);
    ASSERT_EQ(cluster.nodes_size(), 2);
    EXPECT_EQ(cluster.nodes(1).node().SerializeAsString(), oni.SerializeAsString());
    EXPECT_TRUE(cluster.nodes(1).reported_disks().empty());
    EXPECT_EQ(cluster.nodes(0).last_heartbeat_ms(), 0);
    EXPECT_FALSE(cluster.nodes(0).online());
    ASSERT_EQ(cluster.pools_size(), 1);
    EXPECT_EQ(cluster.pools(0).SerializeAsString(), pool.SerializeAsString());
    AssignReplicasRequest reply;
    EXPECT_EQ(after.targets().size(), 2);
    ASSERT_TRUE(after.observe(asura.endpoint(), beat, &reply).ok());
    EXPECT_EQ(reply.assignments_size(), pool.partitions_size() - 1);
    Pool second;
    ASSERT_TRUE(after.create_pool(create, &second).ok());
    EXPECT_EQ(second.id(), pool.id());
    create.set_name("next");
    ASSERT_TRUE(after.create_pool(create, &second).ok());
    EXPECT_EQ(second.id(), pool.id() + 1);
    Node next;
    ASSERT_TRUE(after.register_node(node(ROLE_ONI, kOniPort + 1), &next).ok());
    EXPECT_EQ(next.id(), 2);
}

TEST_F(TopologyTest, FailedCommitPublishesNeitherMemberNorId) {
    bool fail = true;
    Topology topology(
        empty_catalog(),
        [&](const store::UpdateCatalogRequest& change) {
            EXPECT_EQ(change.meta().last_oni_id(), 1);
            EXPECT_EQ(change.nodes_size(), 1);
            EXPECT_TRUE(change.pools().empty());
            return fail ? Status(PAIN_ERR_UNAVAILABLE, "Lost leadership") : Status::OK();
        },
        5s);
    auto oni = node(ROLE_ONI, kOniPort);
    EXPECT_EQ(topology.register_node(oni).error_code(), PAIN_ERR_UNAVAILABLE);
    GetClusterResponse cluster;
    topology.describe(&cluster);
    EXPECT_TRUE(cluster.nodes().empty());
    fail = false;
    ASSERT_TRUE(topology.register_node(oni, &oni).ok());
    EXPECT_EQ(oni.id(), 1);
}

TEST_F(TopologyTest, ExhaustionNeverWrapsOrInvalidatesRetries) {
    auto state = empty_catalog();
    state.meta.set_last_asura_id(UINT32_MAX - 1);
    state.meta.set_last_pool_id(UINT32_MAX - 1);
    Topology topology(std::move(state), commit, 5s);
    Node asura;
    Node oni;
    ASSERT_TRUE(topology.register_node(node(ROLE_ASURA, kFirstAsuraPort), &asura).ok());
    EXPECT_EQ(asura.id(), UINT32_MAX);
    EXPECT_EQ(topology.register_node(node(ROLE_ASURA, kFirstAsuraPort + 1)).error_code(), PAIN_ERR_RESOURCE_EXHAUSTED);
    ASSERT_TRUE(topology.register_node(node(ROLE_ASURA, kFirstAsuraPort), &asura).ok());
    EXPECT_EQ(asura.id(), UINT32_MAX);
    ASSERT_TRUE(topology.register_node(node(ROLE_ONI, kOniPort), &oni).ok());
    AssignReplicasRequest missing;
    ASSERT_TRUE(topology.observe(oni.endpoint(), oni_report(oni)).ok());
    ASSERT_TRUE(topology.observe(asura.endpoint(), asura_report(asura), &missing).ok());
    ASSERT_TRUE(topology.initialize().ok());
    CreatePoolRequest create;
    create.set_name("last");
    create.set_replica_count(1);
    Pool pool;
    for (uint32_t i = 0; i < FileID::kMaxPartition; ++i) {
        create.add_split_keys(fmt::format("/{:05}", i));
    }
    EXPECT_EQ(topology.create_pool(create, &pool).error_code(), PAIN_ERR_RESOURCE_EXHAUSTED);
    create.clear_split_keys();
    ASSERT_TRUE(topology.create_pool(create, &pool).ok());
    EXPECT_EQ(pool.id(), UINT32_MAX);
    create.set_name("overflow");
    EXPECT_EQ(topology.create_pool(create, &pool).error_code(), PAIN_ERR_RESOURCE_EXHAUSTED);
    create.set_name("last");
    ASSERT_TRUE(topology.create_pool(create, &pool).ok());
    EXPECT_EQ(pool.id(), UINT32_MAX);
}

TEST_F(TopologyTest, RebindAnOfflineNodeWithoutReassigningItsNumber) {
    bootstrap(1);
    auto changed = _oni;
    changed.set_endpoint(node(ROLE_ONI, kOniPort + 1).endpoint());
    EXPECT_EQ(_topology.register_node(changed).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    _now += 5s;
    ASSERT_TRUE(_topology.register_node(changed).ok());
    EXPECT_EQ(beat(_oni).error_code(), PAIN_ERR_STALE);
    EXPECT_TRUE(beat(changed).ok());
    ASSERT_EQ(_events.size(), 2);
    EXPECT_FALSE(_events.front().online);
    EXPECT_EQ(_events.front().endpoint, _oni.endpoint());
    EXPECT_TRUE(_events.back().online);
    EXPECT_EQ(_events.back().endpoint, changed.endpoint());
    auto wrong = changed;
    wrong.set_id(changed.id() + 1);
    EXPECT_EQ(beat(wrong).error_code(), PAIN_ERR_STALE);
    EXPECT_EQ(_topology.register_node(wrong).error_code(), PAIN_ERR_ALREADY_EXISTS);
}

TEST_F(TopologyTest, LosingTheLeaseDuringAProbeDiscardsTheReply) {
    struct Oni : proto::oni::OniService {
        void Heartbeat(google::protobuf::RpcController*,
                       const proto::oni::HeartbeatRequest*,
                       proto::oni::HeartbeatResponse* response,
                       google::protobuf::Closure* done) override {
            brpc::ClosureGuard guard(done);
            response->set_cluster_id(kClusterId);
            response->set_oni_id(1);
            // Revoke the lease after receiving the request but before sending the valid reply.
            lost.set_value();
        }
        std::promise<void> lost;
    } oni;
    brpc::Server server;
    ASSERT_EQ(server.AddService(&oni, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_TRUE(common::start_server(server, "127.0.0.1:0", -1).ok());
    ASSERT_TRUE(_topology.register_node(node(ROLE_ONI, server.listen_address().port)).ok());
    auto lost = oni.lost.get_future().share();
    {
        auto worker = start_heartbeats(
            [this, lost] {
                return lost.wait_for(0ms) == std::future_status::ready ? nullptr : _leader;
            },
            1s);
        EXPECT_EQ(lost.wait_for(5s), std::future_status::ready);
    }
    server.Stop(0);
    server.Join();
    auto cluster = describe();
    ASSERT_EQ(cluster.nodes_size(), 1);
    EXPECT_FALSE(cluster.nodes(0).online());
    EXPECT_EQ(cluster.nodes(0).last_heartbeat_ms(), 0);
}

TEST_F(TopologyTest, ProbeRetriesMissingReplicasUntilReported) {
    struct Asura : proto::asura::AsuraService {
        void Heartbeat(google::protobuf::RpcController*,
                       const proto::asura::HeartbeatRequest*,
                       proto::asura::HeartbeatResponse* response,
                       google::protobuf::Closure* done) override {
            brpc::ClosureGuard guard(done);
            response->set_cluster_id(kClusterId);
            response->set_asura_id(1);
            if (running) {
                for (uint32_t id : {1, 2}) {
                    auto* replica = response->add_replicas();
                    replica->set_pool_id(1);
                    replica->set_partition_id(id);
                    replica->set_leader(true);
                }
            }
        }
        void AssignReplicas(google::protobuf::RpcController* controller,
                            const proto::asura::AssignReplicasRequest* request,
                            proto::asura::AssignReplicasResponse*,
                            google::protobuf::Closure* done) override {
            brpc::ClosureGuard guard(done);
            EXPECT_EQ(request->cluster_id(), kClusterId);
            EXPECT_EQ(request->asura_id(), 1);
            EXPECT_EQ(request->assignments_size(), 2);
            if (++attempts == 1) {
                controller->SetFailed("retry");
            }
        }

        std::atomic<int> attempts = 0;
        std::atomic<bool> running = false;
    } asura;
    struct Oni : proto::oni::OniService {
        void Heartbeat(google::protobuf::RpcController*,
                       const proto::oni::HeartbeatRequest*,
                       proto::oni::HeartbeatResponse* response,
                       google::protobuf::Closure* done) override {
            brpc::ClosureGuard guard(done);
            response->set_cluster_id(kClusterId);
            response->set_oni_id(id.load());
            ++probes;
        }
        std::atomic<uint32_t> id = 2;
        std::atomic<int> probes = 0;
    } oni;
    brpc::Server server;
    brpc::Server storage;
    ASSERT_EQ(server.AddService(&asura, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(storage.AddService(&oni, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_TRUE(common::start_server(server, "127.0.0.1:0", -1).ok());
    ASSERT_TRUE(common::start_server(storage, "127.0.0.1:0", -1).ok());
    SCOPE_EXIT {
        server.Stop(0);
        storage.Stop(0);
        server.Join();
        storage.Join();
    };
    // Start probing before registration. A reachable service with the wrong ID stays offline.
    auto worker = start_heartbeats(
        [this] {
            return _leader;
        },
        50ms);
    auto member = node(ROLE_ASURA, server.listen_address().port);
    ASSERT_TRUE(_topology.register_node(member).ok());
    ASSERT_TRUE(_topology.register_node(node(ROLE_ONI, storage.listen_address().port)).ok());
    auto wait_for = [](auto ready) {
        const auto deadline = Topology::Clock::now() + 5s;
        while (!ready() && Topology::Clock::now() < deadline) {
            std::this_thread::sleep_for(10ms);
        }
        return ready();
    };
    ASSERT_TRUE(wait_for([&] {
        return oni.probes >= 2;
    }));
    EXPECT_EQ(_topology.initialize().error_code(), PAIN_ERR_UNAVAILABLE);
    oni.id = 1;
    ASSERT_TRUE(wait_for([&] {
        return _topology.initialize().ok();
    }));
    CreatePoolRequest create;
    create.set_name("logs");
    create.set_replica_count(1);
    create.add_split_keys("/m");
    Pool pool;
    ASSERT_TRUE(_topology.create_pool(create, &pool).ok());
    ASSERT_TRUE(wait_for([&] {
        return asura.attempts >= 3;
    }));
    EXPECT_FALSE(describe().pools(0).ready());
    asura.running = true;
    ASSERT_TRUE(wait_for([&] {
        return describe().pools(0).ready();
    }));
    EXPECT_EQ(describe().pools(0).partitions(0).leader(), member.endpoint());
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
        EXPECT_EQ(common::locate_partition(pool.partitions(), keys[i] + "/0"), &part);
        EXPECT_EQ(common::locate_partition(pool.partitions(), keys[i]), &part);
    }
    EXPECT_EQ(common::locate_partition(pool.partitions(), "/中文"), &pool.partitions(11));
    EXPECT_EQ(load.size(), 4);
    for (const auto& asura : _asuras) {
        EXPECT_EQ(load.at(asura.endpoint()), 9);
    }
    Pool retry;
    ASSERT_TRUE(_topology.create_pool(request, &retry).ok());
    EXPECT_EQ(pool.SerializeAsString(), retry.SerializeAsString());
    request.set_replica_count(1);
    EXPECT_EQ(_topology.create_pool(request, &retry).error_code(), PAIN_ERR_ALREADY_EXISTS);
    request.set_name("another");
    ASSERT_TRUE(_topology.create_pool(request, &retry).ok());
    EXPECT_NE(pool.id(), retry.id());
    EXPECT_EQ(retry.partitions(0).id(), pool.partitions(0).id());
    EXPECT_NE(retry.partitions(0).group(), pool.partitions(0).group());
}

TEST_F(TopologyTest, ConcurrentCreatePublishesOnePlan) {
    bootstrap(3);
    CreatePoolRequest request;
    request.set_name("events");
    std::vector<std::future<Pool>> results;
    constexpr int kNumClients = 8;
    for (int i = 0; i < kNumClients; ++i) {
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

    auto added = node(ROLE_ASURA, kFirstAsuraPort + static_cast<int>(_asuras.size()));
    ASSERT_TRUE(_topology.register_node(added, &added).ok());
    AssignReplicasRequest pending;
    ASSERT_TRUE(beat(added, {}, &pending).ok());
    EXPECT_TRUE(pending.assignments().empty());
    // The new Asura instance has zero replicas, so it is preferred for the next pool.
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
    AssignReplicasRequest existing;
    ASSERT_TRUE(beat(_asuras.front(), {}, &existing).ok());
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
    EXPECT_EQ(common::locate_partition(pool.partitions(), "/db/t099/data"), &pool.partitions(0));
    EXPECT_EQ(common::locate_partition(pool.partitions(), "/db/t100/wal"), &pool.partitions(1));
    EXPECT_EQ(common::locate_partition(pool.partitions(), "/db/t200/data"), &pool.partitions(2));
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
    ASSERT_TRUE(beat(_oni).ok());
    AssignReplicasRequest missing;
    ASSERT_TRUE(beat(_asuras[0], {{left, true}}, &missing).ok());
    ASSERT_EQ(missing.assignments_size(), 1);
    EXPECT_EQ(missing.assignments(0).id(), right);
    EXPECT_EQ(beat(_asuras[0], {{0, false}}).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    ASSERT_TRUE(beat(_asuras[1], {{left, false}, {right, true}}).ok());
    ASSERT_TRUE(_topology.get_pool("events", &pool).ok());
    EXPECT_FALSE(pool.ready());
    EXPECT_EQ(pool.partitions(0).leader(), _asuras[0].endpoint());
    EXPECT_TRUE(pool.partitions(1).leader().empty());
    ASSERT_TRUE(beat(_asuras[2], {{left, false}, {right, false}}).ok());
    ASSERT_TRUE(_topology.get_pool("events", &pool).ok());
    EXPECT_TRUE(pool.ready());
    EXPECT_EQ(pool.partitions(1).active_peers_size(), 2);
    ASSERT_TRUE(beat(_asuras[2], {{left, true}, {right, false}}).ok());
    ASSERT_TRUE(_topology.get_pool("events", &pool).ok());
    EXPECT_FALSE(pool.ready());
    EXPECT_TRUE(pool.partitions(0).leader().empty());
    _now += 5s;
    EXPECT_EQ(_topology.create_pool(request, &pool).error_code(), 0);
    EXPECT_FALSE(pool.ready());
    EXPECT_EQ(pool.SerializeAsString(), original.SerializeAsString());

    auto cluster = describe();
    EXPECT_EQ(cluster.cluster_id(), kClusterId);
    EXPECT_TRUE(cluster.initialized());
    ASSERT_EQ(cluster.nodes_size(), 4);
    for (const auto& member : cluster.nodes()) {
        EXPECT_FALSE(member.online());
        EXPECT_GT(member.last_heartbeat_ms(), 0);
    }
    ASSERT_EQ(cluster.pools_size(), 1);
    EXPECT_EQ(cluster.pools(0).SerializeAsString(), original.SerializeAsString());
    AssignReplicasRequest assignments;
    ASSERT_TRUE(beat(_asuras[0], {}, &assignments).ok());
    EXPECT_EQ(assignments.assignments_size(), 2);
    ASSERT_TRUE(beat(_asuras[0], {{left, true}, {right, true}}).ok());
    ASSERT_TRUE(beat(_asuras[1], {{left, false}, {right, false}}).ok());
    ASSERT_TRUE(_topology.get_pool("events", &pool).ok());
    EXPECT_TRUE(pool.ready());
    EXPECT_EQ(describe().nodes(0).leader_count(), 2);
}

TEST_F(TopologyTest, OfflineAndUnassignedNodesCannotHostReplicas) {
    bootstrap(4);
    _now += 5s;
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(beat(_asuras[i]).ok());
    }
    CreatePoolRequest request;
    request.set_name("samples");
    Pool pool;
    EXPECT_EQ(_topology.create_pool(request, &pool).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    ASSERT_TRUE(beat(_asuras[2]).ok());
    ASSERT_TRUE(_topology.create_pool(request, &pool).ok());
    for (const auto& part : pool.partitions()) {
        EXPECT_EQ(std::ranges::count(part.peers(), _asuras[3].endpoint()), 0);
    }
    EXPECT_EQ(beat(_asuras[3], {{pool.partitions(0).id(), true}}).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    AssignReplicasRequest assignments;
    ASSERT_TRUE(beat(_asuras[3], {}, &assignments).ok());
    EXPECT_TRUE(assignments.assignments().empty());
}

} // namespace
} // namespace pain::yama
