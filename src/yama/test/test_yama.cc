#include <braft/util.h>
#include <brpc/server.h>
#include <butil/files/scoped_temp_dir.h>
#include <gtest/gtest.h>
#include <pain/base/scope_exit.h>
#include <unistd.h>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <thread>
#include "common/rocksdb_store.h"
#include "common/rsm/bridge.h"
#include "yama/yama.h"

namespace pain::yama {
namespace {
using namespace proto::yama;
using store::UpdateCatalogRequest;
using store::UpdateCatalogResponse;

constexpr uint32_t kClusterId = 1;
constexpr uint32_t kUpdateCatalog = static_cast<uint32_t>(OpType::kUpdateCatalog);

UpdateCatalogRequest initial_catalog() {
    UpdateCatalogRequest request;
    auto* meta = request.mutable_meta();
    meta->set_cluster_id(kClusterId);
    meta->set_version(1);
    meta->set_initialized(true);
    meta->set_last_asura_id(1);
    meta->set_last_oni_id(1);
    meta->set_last_pool_id(1);
    for (auto role : {ROLE_ASURA, ROLE_ONI}) {
        auto* node = request.add_nodes();
        node->set_role(role);
        node->set_id(1);
        node->set_endpoint(role == ROLE_ASURA ? "127.0.0.1:8001" : "127.0.0.1:8101");
    }
    auto* pool = request.add_pools();
    pool->set_cluster_id(kClusterId);
    pool->set_id(1);
    pool->set_name("data");
    pool->set_replica_count(1);
    auto* part = pool->add_partitions();
    part->set_cluster_id(kClusterId);
    part->set_pool_id(1);
    part->set_id(1);
    part->set_group("1-1-1");
    part->add_peers(request.nodes(0).endpoint());
    return request;
}

UpdateCatalogRequest disk_update(const UpdateCatalogRequest& initial) {
    UpdateCatalogRequest delta;
    *delta.add_nodes() = initial.nodes(1);
    delta.mutable_nodes(0)->add_disks()->set_index(2);
    return delta;
}

// A single peer uses braft's local log and snapshot storage without network traffic.
common::RsmPtr start_replica(brpc::Server* server, const butil::FilePath& root, common::StorePtr store) {
    using namespace std::chrono_literals;
    butil::EndPoint address;
    boost::intrusive_ptr<Yama> yama = new Yama(std::move(store), kClusterId);
    if (!yama->load().ok() || butil::str2endpoint("127.0.0.1:0", &address) != 0 ||
        braft::add_service(server, address) != 0) {
        return nullptr;
    }
    braft::NodeOptions options;
    options.initial_conf.add_peer(braft::PeerId(address));
    options.log_uri = "local://" + root.Append("log").value();
    options.raft_meta_uri = "local://" + root.Append("raft_meta").value();
    options.snapshot_uri = "local://" + root.Append("snapshot").value();
    options.snapshot_interval_s = 0;
    common::RsmPtr rsm = new common::Rsm(address, "yama", options, yama);
    if (rsm->start() != 0) {
        return nullptr;
    }
    auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!rsm->is_leader() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(10ms);
    }
    return rsm;
}

TEST(YamaDeathTest, RecoversUnflushedUpdateByReplay) {
    // The re-executed child creates a fresh directory in the test workspace.
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    auto directory = [](pid_t pid) {
        return butil::FilePath("yama-crash-" + std::to_string(pid));
    };
    auto initial = initial_catalog();
    auto delta = disk_update(initial);
    ASSERT_EXIT(
        {
            auto root = directory(getppid());
            auto db = root.Append("db").value();
            brpc::Server server;
            common::RocksdbStorePtr store;
            if (!std::filesystem::create_directory(root.value()) ||
                !common::RocksdbStore::open(db.c_str(), &store).ok()) {
                std::_Exit(1);
            }
            auto rsm = start_replica(&server, root, store);
            UpdateCatalogResponse response;
            if (!rsm || !rsm->is_leader() ||
                !common::bridge<Yama>(kUpdateCatalog, Yama::kOpVersion, rsm, initial, &response).get().ok()) {
                std::_Exit(1);
            }
            braft::SynchronizedClosure snapshot;
            rsm->_node->snapshot(&snapshot);
            snapshot.wait();
            if (!snapshot.status().ok() ||
                !common::bridge<Yama>(kUpdateCatalog, Yama::kOpVersion, rsm, delta, &response).get().ok()) {
                std::_Exit(1);
            }
            std::_Exit(0); // Skip DB::Close and its final memtable flush.
        },
        testing::ExitedWithCode(0),
        "");

    butil::ScopedTempDir dir;
    ASSERT_TRUE(dir.Set(directory(getpid())));
    auto db = dir.path().Append("db").value();
    common::RocksdbStorePtr store;
    ASSERT_TRUE(std::filesystem::is_directory(db));
    ASSERT_TRUE(common::RocksdbStore::open(db.c_str(), &store).ok());
    std::string value;
    ASSERT_TRUE(store->hget("catalog", "node/oni/1", &value).ok());
    EXPECT_EQ(value, initial.nodes(1).SerializeAsString());
    std::string before;
    ASSERT_TRUE(store->hget("meta", "applied_index", &before).ok());

    brpc::Server server;
    auto rsm = start_replica(&server, dir.path(), store);
    ASSERT_NE(rsm, nullptr);
    SCOPE_EXIT {
        rsm->shutdown();
        rsm->join();
    };
    ASSERT_TRUE(rsm->is_leader());
    ASSERT_TRUE(store->hget("catalog", "node/oni/1", &value).ok());
    EXPECT_EQ(value, delta.nodes(0).SerializeAsString());
    ASSERT_TRUE(store->hget("meta", "applied_index", &value).ok());
    EXPECT_GT(std::stoll(value), std::stoll(before));
}

class YamaTest : public testing::Test {
protected:
    void SetUp() override {
        ASSERT_TRUE(_dir.CreateUniqueTempDir());
        open();
    }

    void open() {
        ASSERT_TRUE(common::RocksdbStore::open(_dir.path().Append("db").value().c_str(), &_store).ok());
        _yama = new Yama(_store, kClusterId);
        ASSERT_TRUE(_yama->load().ok());
    }

    common::ApplyResult apply(const UpdateCatalogRequest& request, int64_t index) {
        UpdateCatalogResponse response;
        return _yama->process(Yama::kOpVersion, &request, &response, index);
    }

    std::string read(std::string_view key, std::string_view field) const {
        std::string value;
        auto status = _store->hget(key, field, &value);
        EXPECT_TRUE(status.ok()) << status.error_str();
        return value;
    }

    butil::ScopedTempDir _dir;
    common::RocksdbStorePtr _store;
    boost::intrusive_ptr<Yama> _yama;
};

TEST_F(YamaTest, RejectsAPlanFromAnEarlierLeaderTerm) {
    brpc::Server server;
    auto rsm = start_replica(&server, _dir.path(), _store);
    ASSERT_NE(rsm, nullptr);
    SCOPE_EXIT {
        rsm->shutdown();
        rsm->join();
    };
    ASSERT_TRUE(rsm->is_leader());
    braft::NodeStatus leader;
    rsm->_node->get_status(&leader);
    auto request = initial_catalog();
    UpdateCatalogResponse response;
    auto submit = [&](int64_t term) {
        return common::bridge<Yama>(kUpdateCatalog, Yama::kOpVersion, rsm, request, &response, term).get();
    };
    EXPECT_FALSE(submit(leader.term - 1).ok());
    EXPECT_FALSE(_store->hexists("catalog", "meta"));
    EXPECT_FALSE(_store->hexists("meta", "applied_index"));
    ASSERT_TRUE(submit(leader.term).ok());
    EXPECT_EQ(read("catalog", "meta"), request.meta().SerializeAsString());
}

TEST_F(YamaTest, UpdatesOnlyChangedRecordsAndReplaysOnce) {
    auto initial = initial_catalog();
    ASSERT_TRUE(apply(initial, 1).status.ok());
    EXPECT_EQ(read("catalog", "node/asura/1"), initial.nodes(0).SerializeAsString());
    EXPECT_EQ(read("catalog", "node/oni/1"), initial.nodes(1).SerializeAsString());
    EXPECT_EQ(read("catalog", "meta"), initial.meta().SerializeAsString());
    EXPECT_EQ(read("catalog", "pool/1"), initial.pools(0).SerializeAsString());
    EXPECT_EQ(read("meta", "applied_index"), "1");

    auto delta = disk_update(initial);
    ASSERT_TRUE(apply(delta, 3).status.ok());
    _yama.reset();
    _store.reset();
    open();
    ASSERT_TRUE(apply(initial, 1).status.ok());
    ASSERT_TRUE(apply(initial, 3).status.ok());
    EXPECT_EQ(read("catalog", "node/oni/1"), delta.nodes(0).SerializeAsString());
    EXPECT_EQ(read("catalog", "pool/1"), initial.pools(0).SerializeAsString());
    EXPECT_EQ(read("meta", "applied_index"), "3");
}

TEST_F(YamaTest, RollbackIncludesEarlierRecordsAndIndex) {
    auto initial = initial_catalog();
    ASSERT_TRUE(apply(initial, 1).status.ok());
    auto update = initial;
    update.mutable_meta()->set_last_oni_id(2);
    update.mutable_nodes(1)->set_id(2);
    update.mutable_pools(0)->mutable_partitions(0)->set_leader("uncommitted");
    auto failure = apply(update, 2);
    EXPECT_TRUE(failure.fatal);
    EXPECT_FALSE(failure.status.ok());
    EXPECT_FALSE(_store->hexists("catalog", "node/oni/2"));
    EXPECT_EQ(read("catalog", "meta"), initial.meta().SerializeAsString());
    EXPECT_EQ(read("meta", "applied_index"), "1");
    update.mutable_pools(0)->mutable_partitions(0)->clear_leader();
    ASSERT_TRUE(apply(update, 2).status.ok());
    EXPECT_EQ(read("catalog", "node/oni/2"), update.nodes(1).SerializeAsString());
    EXPECT_EQ(read("meta", "applied_index"), "2");
    EXPECT_TRUE(apply(initial, 3).fatal);
}

TEST_F(YamaTest, RejectsInvalidEntriesBeforeTheFirstCommit) {
    auto initial = initial_catalog();
    EXPECT_EQ(_yama->op_factory()->create(0, Yama::kOpVersion, nullptr), nullptr);
    EXPECT_TRUE(_yama->process(Yama::kOpVersion + 1, &initial, nullptr, 1).fatal);
    EXPECT_TRUE(apply(initial, 0).fatal);
    EXPECT_TRUE(apply(disk_update(initial), 1).fatal);
    auto invalid = initial;
    invalid.mutable_meta()->set_cluster_id(kClusterId + 1);
    EXPECT_TRUE(apply(invalid, 1).fatal);
    invalid = initial;
    invalid.mutable_nodes(0)->set_role(ROLE_UNKNOWN);
    EXPECT_TRUE(apply(invalid, 1).fatal);
    invalid = initial;
    *invalid.add_nodes() = initial.nodes(0);
    EXPECT_TRUE(apply(invalid, 1).fatal);
    invalid = initial;
    invalid.mutable_pools(0)->set_ready(true);
    EXPECT_TRUE(apply(invalid, 1).fatal);
    EXPECT_FALSE(_store->hgetall("catalog")->valid());
    EXPECT_FALSE(_store->hexists("meta", "applied_index"));
    ASSERT_TRUE(_store->hset("meta", "applied_index", "1").ok());
    EXPECT_FALSE(_yama->load().ok());
}

TEST_F(YamaTest, SnapshotRestoresReplayBoundary) {
    auto initial = initial_catalog();
    ASSERT_TRUE(apply(initial, 1).status.ok());
    // Container accepts a directory view that need not end at a null terminator.
    common::Container& container = *_yama;
    const auto current = _dir.path().Append("snapshot").Append("CURRENT").value();
    const auto path = std::string_view(current).substr(0, current.rfind('/'));
    std::vector<std::string> files;
    ASSERT_TRUE(container.save_snapshot(path, &files).ok());
    ASSERT_FALSE(files.empty());
    for (const auto& file : files) {
        EXPECT_TRUE(std::filesystem::is_regular_file(std::filesystem::path(path) / file));
    }
    auto delta = disk_update(initial);
    ASSERT_TRUE(apply(delta, 2).status.ok());
    ASSERT_TRUE(container.load_snapshot(path).ok());
    EXPECT_EQ(read("catalog", "node/oni/1"), initial.nodes(1).SerializeAsString());
    EXPECT_EQ(read("meta", "applied_index"), "1");
    ASSERT_TRUE(apply(delta, 2).status.ok());
    EXPECT_EQ(read("catalog", "node/oni/1"), delta.nodes(0).SerializeAsString());
    EXPECT_EQ(read("meta", "applied_index"), "2");
}

TEST_F(YamaTest, DamagedCatalogCannotBecomeAnEmptyReplica) {
    auto initial = initial_catalog();
    ASSERT_TRUE(apply(initial, 1).status.ok());
    EXPECT_EQ(Yama(_store, kClusterId + 1).load().error_code(), PAIN_ERR_FAILED_PRECONDITION);
    ASSERT_TRUE(_store->hset("catalog", "meta", "truncated").ok());
    EXPECT_FALSE(_yama->load().ok());
    auto meta = initial.meta();
    meta.set_version(2);
    ASSERT_TRUE(_store->hset("catalog", "meta", meta.SerializeAsString()).ok());
    EXPECT_EQ(_yama->load().error_code(), PAIN_ERR_UNIMPLEMENTED);
    meta = initial.meta();
    meta.set_last_oni_id(0);
    ASSERT_TRUE(_store->hset("catalog", "meta", meta.SerializeAsString()).ok());
    EXPECT_FALSE(_yama->load().ok());
    ASSERT_TRUE(_store->hset("catalog", "meta", initial.meta().SerializeAsString()).ok());
    auto pool = initial.pools(0);
    pool.mutable_partitions(0)->set_peers(0, initial.nodes(1).endpoint());
    ASSERT_TRUE(_store->hset("catalog", "pool/1", pool.SerializeAsString()).ok());
    EXPECT_FALSE(_yama->load().ok());
    ASSERT_TRUE(_store->hset("catalog", "pool/1", initial.pools(0).SerializeAsString()).ok());
    ASSERT_TRUE(_yama->load().ok());
    ASSERT_TRUE(_store->hset("catalog", "node/oni/1", initial.nodes(0).SerializeAsString()).ok());
    EXPECT_FALSE(_yama->load().ok());
    ASSERT_TRUE(_store->hset("catalog", "node/oni/1", initial.nodes(1).SerializeAsString()).ok());
    for (const auto* index : {"1x", "-1", "0", "", "9223372036854775808"}) {
        ASSERT_TRUE(_store->hset("meta", "applied_index", index).ok());
        EXPECT_FALSE(_yama->load().ok());
    }
    ASSERT_TRUE(_store->hdel("meta", "applied_index").ok());
    EXPECT_FALSE(_yama->load().ok());
    ASSERT_TRUE(_store->hdel("catalog", "meta").ok());
    EXPECT_FALSE(_yama->load().ok());
}

} // namespace
} // namespace pain::yama
