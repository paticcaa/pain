#include <brpc/closure_guard.h>
#include <butil/files/scoped_temp_dir.h>
#include <gtest/gtest.h>
#include <pain/base/scope_exit.h>
#include <pain/base/uuid.h>
#include <pain/pain.h>
#include <pain/proto/asura.pb.h>
#include <rocksdb/db.h>
#include <atomic>
#include <future>
#include <set>
#include <thread>
#include <vector>
#include "common/cluster/heartbeat.h"
#include "common/cluster/range.h"
#include "common/cluster/server.h"
#include "common/object_id_util.h"
#include "yama/topology.h"
#include "yama/yama_service_impl.h"

namespace pain::yama {
namespace {
using namespace std::chrono_literals;
using namespace proto::yama;
using proto::yama::Pool;

constexpr int kFirstAsuraPort = 8001;
constexpr int kOniPort = 8101;
constexpr auto kHeartbeatTimeout = 5s;

class TopologyTest : public testing::Test {
protected:
    void SetUp() override {
        ASSERT_TRUE(_dir.CreateUniqueTempDir());
        ASSERT_TRUE(_topology.open(_dir.path().value(), kClusterId, true).ok());
        _session = describe().session_id();
    }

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
        request.set_cluster_id(kClusterId);
        request.set_session_id(_session);
        *request.mutable_node() = member;
        for (const auto& [id, leader] : reports) {
            auto* report = request.add_replicas();
            report->set_pool_id(1);
            report->set_partition_id(id);
            report->set_leader(leader);
        }
        HeartbeatResponse ignored;
        return _topology.heartbeat(request, response != nullptr ? response : &ignored);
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

    butil::ScopedTempDir _dir;
    Topology::Clock::time_point _now;
    std::vector<MemberEvent> _events;
    MemberEventSink _record = [this](const MemberEvent& event) {
        _events.push_back(event);
    };
    Topology _topology{kHeartbeatTimeout, std::ref(_record), [this] {
                           return _now;
                       }};
    static constexpr uint32_t kClusterId = 1;
    std::string _session;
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
    EXPECT_EQ(beat(oni, {{1, true}}).error_code(), PAIN_ERR_INVALID_ARGUMENT);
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
    EXPECT_EQ(beat(oni).error_code(), PAIN_ERR_PERMISSION_DENIED);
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
    EXPECT_EQ(beat(node(ROLE_ASURA, kOniPort)).error_code(), PAIN_ERR_PERMISSION_DENIED);
    EXPECT_EQ(beat(node(ROLE_ONI, kOniPort + 1)).error_code(), PAIN_ERR_PERMISSION_DENIED);
    EXPECT_EQ(beat(oni, {{1, true}}).error_code(), PAIN_ERR_INVALID_ARGUMENT);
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
    HeartbeatRequest request;
    request.set_cluster_id(kClusterId);
    request.set_session_id(_session);
    *request.mutable_node() = oni;
    request.add_disks()->set_index(0);
    request.add_disks()->set_index(1);
    HeartbeatResponse reply;
    EXPECT_EQ(_topology.heartbeat(request, &reply).error_code(), PAIN_ERR_NOT_FOUND);
    auto current = describe().nodes(0);
    EXPECT_TRUE(current.online());
    EXPECT_EQ(current.node().disks_size(), 1);
    ASSERT_EQ(current.reported_disks_size(), 1);
    EXPECT_EQ(current.reported_disks(0).index(), 0);

    _now += 5s;
    EXPECT_EQ(_topology.heartbeat(request, &reply).error_code(), PAIN_ERR_NOT_FOUND);
    ASSERT_EQ(_events.size(), 2);
    EXPECT_TRUE(_events.back().online);

    oni.add_disks()->set_index(1);
    ASSERT_TRUE(_topology.register_node(oni).ok());
    EXPECT_EQ(describe().nodes(0).reported_disks_size(), 1);
    ASSERT_TRUE(_topology.heartbeat(request, &reply).ok());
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
    YamaServiceImpl yama_service(_topology);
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
        HeartbeatRequest heartbeat;
        heartbeat.set_cluster_id(kClusterId);
        heartbeat.set_session_id(_session);
        *heartbeat.mutable_node() = _asuras.front();
        while (!stop.stop_requested()) {
            HeartbeatResponse response;
            ASSERT_TRUE(_topology.heartbeat(heartbeat, &response).ok());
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
    // membership changes, even while the replica host is sending heartbeats.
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
    ASSERT_TRUE(beat(_asuras[0], {}, &response).ok());
    ASSERT_EQ(response.assignments_size(), 2);
    ASSERT_TRUE(beat(_asuras[0], {{left, true}}, &response).ok());
    ASSERT_EQ(response.assignments_size(), 1);
    EXPECT_EQ(response.assignments(0).id(), right);

    _now += 4s;
    HeartbeatRequest duplicate;
    duplicate.set_cluster_id(kClusterId);
    duplicate.set_session_id(_session);
    *duplicate.mutable_node() = _asuras[0];
    for (int i = 0; i < 2; ++i) {
        auto* report = duplicate.add_replicas();
        report->set_pool_id(pool.id());
        report->set_partition_id(right);
    }
    EXPECT_EQ(_topology.heartbeat(duplicate, &response).error_code(), PAIN_ERR_INVALID_ARGUMENT);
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
    HeartbeatRequest beat;
    beat.set_cluster_id(kClusterId);
    CreatePoolRequest create;
    create.set_name("data");
    create.set_replica_count(1);
    Pool pool;
    {
        Topology before(5s);
        ASSERT_TRUE(before.open(path, kClusterId, true).ok());
        ASSERT_TRUE(before.register_node(asura, &asura).ok());
        oni.set_host("host01");
        oni.set_rack("rack01");
        oni.set_region("east");
        oni.set_zone("a");
        oni.add_disks()->set_index(0);
        ASSERT_TRUE(before.register_node(oni, &oni).ok());
        EXPECT_EQ(asura.id(), 1);
        EXPECT_EQ(oni.id(), 1);
        GetClusterResponse cluster;
        before.describe(&cluster);
        beat.set_session_id(cluster.session_id());
        HeartbeatResponse reply;
        for (const auto& member : {oni, asura}) {
            *beat.mutable_node() = member;
            ASSERT_TRUE(before.heartbeat(beat, &reply).ok());
        }
        ASSERT_TRUE(before.initialize().ok());
        ASSERT_TRUE(before.create_pool(create, &pool).ok());
        auto* report = beat.add_replicas();
        report->set_partition_id(1);
        report->set_pool_id(pool.id());
        report->set_leader(true);
        ASSERT_TRUE(before.heartbeat(beat, &reply).ok());
    }
    {
        Topology wrong(5s);
        EXPECT_EQ(wrong.open(path, kClusterId + 1).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    }
    Topology after(5s, [](const MemberEvent&) {
        ADD_FAILURE() << "A new session has no previous heartbeats";
    });
    ASSERT_TRUE(after.open(path, kClusterId).ok());
    after.check_heartbeats();
    GetClusterResponse cluster;
    after.describe(&cluster);
    EXPECT_TRUE(cluster.initialized());
    EXPECT_EQ(cluster.cluster_id(), kClusterId);
    EXPECT_NE(cluster.session_id(), beat.session_id());
    ASSERT_EQ(cluster.nodes_size(), 2);
    EXPECT_EQ(cluster.nodes(1).node().SerializeAsString(), oni.SerializeAsString());
    EXPECT_TRUE(cluster.nodes(1).reported_disks().empty());
    EXPECT_EQ(cluster.nodes(0).last_heartbeat_ms(), 0);
    EXPECT_FALSE(cluster.nodes(0).online());
    ASSERT_EQ(cluster.pools_size(), 1);
    EXPECT_EQ(cluster.pools(0).SerializeAsString(), pool.SerializeAsString());
    HeartbeatResponse reply;
    EXPECT_EQ(after.heartbeat(beat, &reply).error_code(), PAIN_ERR_STALE);
    beat.set_session_id(cluster.session_id());
    ASSERT_TRUE(after.heartbeat(beat, &reply).ok());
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

TEST_F(TopologyTest, ARestartCannotInitializeAMissingOrCorruptCatalog) {
    butil::ScopedTempDir directory;
    ASSERT_TRUE(directory.CreateUniqueTempDir());
    const auto& path = directory.path().value();
    EXPECT_EQ(Topology(5s).open(path, kClusterId).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    EXPECT_EQ(Topology(5s).open(path, 0, true).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    ASSERT_TRUE(Topology(5s).open(path, kClusterId, true).ok());
    auto replace = [&](const std::string& record) {
        std::unique_ptr<rocksdb::DB> db;
        ASSERT_TRUE(rocksdb::DB::Open({}, path, &db).ok());
        if (record.empty()) {
            ASSERT_TRUE(db->Delete({}, "catalog").ok());
        } else {
            ASSERT_TRUE(db->Put({}, "catalog", record).ok());
        }
    };
    replace("");
    EXPECT_EQ(Topology(5s).open(path, kClusterId, true).error_code(), PAIN_ERR_IO_ERROR);
    replace("truncated");
    EXPECT_EQ(Topology(5s).open(path, kClusterId).error_code(), PAIN_ERR_IO_ERROR);
    Catalog state;
    state.set_version(2);
    state.set_cluster_id(kClusterId);
    replace(state.SerializeAsString());
    EXPECT_EQ(Topology(5s).open(path, kClusterId).error_code(), PAIN_ERR_UNIMPLEMENTED);
    state.set_version(1);
    *state.add_nodes() = node(ROLE_ONI, kOniPort);
    state.mutable_nodes(0)->set_id(1);
    replace(state.SerializeAsString()); // last_oni_id is behind this member
    EXPECT_EQ(Topology(5s).open(path, kClusterId).error_code(), PAIN_ERR_IO_ERROR);
}

TEST_F(TopologyTest, ExhaustionNeverWrapsOrInvalidatesRetries) {
    butil::ScopedTempDir directory;
    ASSERT_TRUE(directory.CreateUniqueTempDir());
    const auto& path = directory.path().value();
    ASSERT_TRUE(Topology(5s).open(path, kClusterId, true).ok());
    {
        Catalog state;
        state.set_version(1);
        state.set_cluster_id(kClusterId);
        state.set_last_asura_id(UINT32_MAX - 1);
        state.set_last_pool_id(UINT32_MAX - 1);
        std::unique_ptr<rocksdb::DB> db;
        ASSERT_TRUE(rocksdb::DB::Open({}, path, &db).ok());
        ASSERT_TRUE(db->Put({}, "catalog", state.SerializeAsString()).ok());
    }
    Topology topology(5s);
    ASSERT_TRUE(topology.open(path, kClusterId).ok());
    GetClusterResponse cluster;
    topology.describe(&cluster);
    Node asura;
    Node oni;
    ASSERT_TRUE(topology.register_node(node(ROLE_ASURA, kFirstAsuraPort), &asura).ok());
    EXPECT_EQ(asura.id(), UINT32_MAX);
    EXPECT_EQ(topology.register_node(node(ROLE_ASURA, kFirstAsuraPort + 1)).error_code(), PAIN_ERR_RESOURCE_EXHAUSTED);
    ASSERT_TRUE(topology.register_node(node(ROLE_ASURA, kFirstAsuraPort), &asura).ok());
    EXPECT_EQ(asura.id(), UINT32_MAX);
    ASSERT_TRUE(topology.register_node(node(ROLE_ONI, kOniPort), &oni).ok());
    for (const auto& member : {asura, oni}) {
        HeartbeatRequest request;
        *request.mutable_node() = member;
        request.set_cluster_id(kClusterId);
        request.set_session_id(cluster.session_id());
        HeartbeatResponse reply;
        ASSERT_TRUE(topology.heartbeat(request, &reply).ok());
    }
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
    EXPECT_EQ(beat(_oni).error_code(), PAIN_ERR_PERMISSION_DENIED);
    EXPECT_TRUE(beat(changed).ok());
    ASSERT_EQ(_events.size(), 2);
    EXPECT_FALSE(_events.front().online);
    EXPECT_EQ(_events.front().endpoint, _oni.endpoint());
    EXPECT_TRUE(_events.back().online);
    EXPECT_EQ(_events.back().endpoint, changed.endpoint());
    auto wrong = changed;
    wrong.set_id(changed.id() + 1);
    EXPECT_EQ(beat(wrong).error_code(), PAIN_ERR_PERMISSION_DENIED);
    EXPECT_EQ(_topology.register_node(wrong).error_code(), PAIN_ERR_ALREADY_EXISTS);
}

TEST_F(TopologyTest, HeartbeatRejoinsANewSessionWithoutRestartingTheSameGroups) {
    struct Host : common::ReplicaHost {
        void assign(const proto::Partition&) override {}
        void report(HeartbeatRequest*) const override {}
        void stop() override {
            ++stops;
        }
        int stops = 0;
    } host;
    YamaServiceImpl yama_service(_topology);
    brpc::Server server;
    ASSERT_EQ(server.AddService(&yama_service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_TRUE(common::start_server(server, "127.0.0.1:0", -1).ok());
    SCOPE_EXIT {
        server.Stop(0);
        server.Join();
    };
    common::Heartbeat heartbeat;
    ASSERT_EQ(heartbeat._channel.Init(server.listen_address(), nullptr), 0);
    heartbeat._replicas = &host;
    heartbeat._node = node(ROLE_ASURA, kFirstAsuraPort);
    heartbeat._cluster_id = kClusterId;
    heartbeat._session_id = _session;
    EXPECT_EQ(heartbeat.send().error_code(), PAIN_ERR_PERMISSION_DENIED);
    EXPECT_EQ(host.stops, 0);
    EXPECT_EQ(heartbeat.cluster_id(), kClusterId);

    ASSERT_TRUE(_topology.register_node(heartbeat._node, &heartbeat._node).ok());
    ASSERT_TRUE(heartbeat.send().ok());
    heartbeat._session_id = "previous-session";
    EXPECT_EQ(heartbeat.send().error_code(), PAIN_ERR_STALE);
    EXPECT_FALSE(heartbeat._joined.load());
    EXPECT_EQ(heartbeat._session_id, _session);
    EXPECT_EQ(host.stops, 0);
    EXPECT_TRUE(heartbeat.send().ok());
    EXPECT_EQ(heartbeat.cluster_id(), kClusterId);
    EXPECT_TRUE(heartbeat._joined.load());
    EXPECT_EQ(host.stops, 0);
    heartbeat._cluster_id = kClusterId + 1;
    EXPECT_EQ(heartbeat.send().error_code(), PAIN_ERR_STALE);
    EXPECT_EQ(host.stops, 1);
    EXPECT_FALSE(heartbeat._joined.load());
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
    HeartbeatResponse pending;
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
    HeartbeatResponse existing;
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
    HeartbeatResponse oni_response;
    ASSERT_TRUE(beat(_oni, {}, &oni_response).ok());
    EXPECT_TRUE(oni_response.assignments().empty());
    HeartbeatResponse missing;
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
    HeartbeatResponse assignments;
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
    HeartbeatResponse assignments;
    ASSERT_TRUE(beat(_asuras[3], {}, &assignments).ok());
    EXPECT_TRUE(assignments.assignments().empty());
}

} // namespace
} // namespace pain::yama
