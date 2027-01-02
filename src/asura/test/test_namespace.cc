#include <gtest/gtest.h>
#include <pain/base/path.h>
#include <filesystem>
#include "asura/asura.h"
#include "asura/mock/mock_placement_policy.h"
#include "asura/namespace.h"
#include "common/cluster/range.h"
#include "common/object_id_util.h"
#include "common/rocksdb_store.h"

namespace pain::asura {
namespace {

class TestNamespace : public ::testing::Test {
protected:
    void SetUp() override {
        make_temp_dir_or_die(&_data_path);
        ASSERT_TRUE(common::RocksdbStore::open(_data_path.c_str(), &_store).ok());
    }

    void TearDown() override {
        _store.reset();
        std::filesystem::remove_all(_data_path);
    }

    static proto::FileInfo info(proto::FileType type = proto::FILE_TYPE_FILE) {
        proto::FileInfo result;
        result.set_type(type);
        return result;
    }

    static Status create(Namespace ns, std::string_view path, proto::FileType type = proto::FILE_TYPE_FILE) {
        auto file = info(type);
        return ns.create(path, &file).status;
    }

    static constexpr common::PartitionKey kKey{1, 2, 3};
    std::string _data_path = "/tmp/test_namespace_XXXXXX";
    common::RocksdbStorePtr _store;
};

TEST_F(TestNamespace, LookupByFullPath) {
    auto txn = _store->begin_txn();
    Namespace ns(*txn, kKey);
    auto file = info();
    auto other = info();
    ASSERT_TRUE(ns.create("/a/b/c", &file).status.ok());
    ASSERT_TRUE(ns.create("/x/b/c", &other).status.ok());
    EXPECT_EQ(ns.create("/a/b/c", &other).status.error_code(), PAIN_ERR_ALREADY_EXISTS);
    EXPECT_EQ(create(ns, "/").error_code(), PAIN_ERR_FAILED_PRECONDITION);
    ASSERT_TRUE(txn->commit().ok());

    Namespace committed(*_store, kKey);
    proto::FileInfo result;
    ASSERT_TRUE(committed.lookup("/a/b/c", &result).ok());
    EXPECT_EQ(result.SerializeAsString(), file.SerializeAsString());
    ASSERT_TRUE(committed.lookup("/x/b/c", &result).ok());
    EXPECT_EQ(result.SerializeAsString(), other.SerializeAsString());
    EXPECT_EQ(committed.lookup("/a/b", &result).error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_EQ(committed.lookup("/a/b/c/d", &result).error_code(), PAIN_ERR_NOT_FOUND);
}

TEST_F(TestNamespace, MissingMetadataIsNotAMissingPath) {
    Namespace ns(*_store, kKey);
    auto file = info();
    ASSERT_TRUE(ns.create("/wal", &file).status.ok());
    ASSERT_TRUE(_store->hdel("file_info", file.file_id().value()).ok());
    EXPECT_EQ(ns.lookup("/wal", &file).error_code(), PAIN_ERR_INTERNAL);
    EXPECT_EQ(ns.lookup("/missing", &file).error_code(), PAIN_ERR_NOT_FOUND);
}

TEST_F(TestNamespace, TransactionIsolation) {
    auto txn = _store->begin_txn();
    Namespace ns(*txn, kKey);
    ASSERT_TRUE(create(ns, "/a/b").ok());
    EXPECT_FALSE(Namespace::empty(*txn));
    EXPECT_TRUE(Namespace::empty(*_store));
    ASSERT_TRUE(txn->rollback().ok());
    EXPECT_TRUE(Namespace::empty(*_store));
}

TEST_F(TestNamespace, RemoveOnlyExactPath) {
    auto txn = _store->begin_txn();
    Namespace ns(*txn, kKey);
    ASSERT_TRUE(create(ns, "/a", proto::FILE_TYPE_DIRECTORY).ok());
    ASSERT_TRUE(create(ns, "/a/b").ok());
    ASSERT_TRUE(ns.remove("/a").status.ok());
    EXPECT_EQ(ns.remove("/a").status.error_code(), PAIN_ERR_NOT_FOUND);
    proto::FileInfo result;
    EXPECT_TRUE(ns.lookup("/a/b", &result).ok());
    ASSERT_TRUE(ns.remove("/a/b").status.ok());
    ASSERT_TRUE(txn->commit().ok());
    EXPECT_TRUE(Namespace::empty(*_store));
}

TEST_F(TestNamespace, PrefixScanUsesLexicographicOrder) {
    auto txn = _store->begin_txn();
    Namespace ns(*txn, kKey);
    ASSERT_TRUE(create(ns, "/a/z").ok());
    ASSERT_TRUE(create(ns, "/a/b/deep").ok());
    ASSERT_TRUE(create(ns, "/a/b", proto::FILE_TYPE_DIRECTORY).ok());
    ASSERT_TRUE(create(ns, "/aa/c").ok());
    auto file = info();
    ASSERT_TRUE(ns.create("/a/c", &file).status.ok());
    google::protobuf::RepeatedPtrField<proto::DirEntry> entries;
    ASSERT_TRUE(ns.list("/a", &entries).ok());
    ASSERT_EQ(entries.size(), 3);
    ASSERT_TRUE(txn->commit().ok());
    entries.Clear();
    ASSERT_TRUE(Namespace(*_store, kKey).list("/a", &entries).ok());
    ASSERT_EQ(entries.size(), 3);
    EXPECT_EQ(entries[0].name(), "b");
    EXPECT_EQ(entries[0].type(), proto::FILE_TYPE_DIRECTORY);
    EXPECT_EQ(entries[1].name(), "c");
    EXPECT_EQ(entries[1].type(), proto::FILE_TYPE_FILE);
    EXPECT_EQ(entries[1].file_id().SerializeAsString(), file.file_id().SerializeAsString());
    EXPECT_EQ(entries[2].name(), "z");
}

TEST_F(TestNamespace, SequenceCommitsWithEntryAndSurvivesDeletion) {
    auto txn = _store->begin_txn();
    Namespace ns(*txn, kKey);
    auto file = info();
    ASSERT_TRUE(ns.create("/x", &file).status.ok());
    FileID original;
    ASSERT_TRUE(common::from_proto(file.file_id(), &original).ok());
    EXPECT_EQ(original.local_seq(), 1);
    ASSERT_TRUE(txn->rollback().ok());
    txn = _store->begin_txn();
    Namespace retry(*txn, kKey);
    ASSERT_TRUE(retry.create("/x", &file).status.ok());
    EXPECT_EQ(file.file_id().value(), original.as_bytes());
    EXPECT_EQ(retry.create("/x", &file).status.error_code(), PAIN_ERR_ALREADY_EXISTS);
    ASSERT_TRUE(retry.remove("/x").status.ok());
    ASSERT_TRUE(txn->commit().ok());

    txn = _store->begin_txn();
    ASSERT_TRUE(Namespace(*txn, kKey).create("/x", &file).status.ok());
    FileID recreated;
    ASSERT_TRUE(common::from_proto(file.file_id(), &recreated).ok());
    EXPECT_EQ(recreated.local_seq(), 2);
    EXPECT_EQ(recreated.partition_id(), kKey.partition_id);
    EXPECT_EQ(recreated.pool_id(), kKey.pool_id);
    EXPECT_EQ(recreated.cluster_id(), kKey.cluster_id);
    ASSERT_TRUE(txn->commit().ok());
}

TEST_F(TestNamespace, StopReplayOnLostCounterButNotOnDuplicateCreates) {
    Asura asura(_store, kKey);
    ASSERT_TRUE(asura.load().ok());
    proto::asura::store::CreateFileRequest request;
    proto::asura::store::CreateFileResponse response;
    request.set_path("/first");
    auto apply = [&](int64_t index) {
        return asura.process(Asura::kOpVersion, &request, &response, index);
    };
    ASSERT_TRUE(apply(1).status.ok());
    auto duplicate = apply(2);
    EXPECT_FALSE(duplicate.fatal);
    EXPECT_EQ(duplicate.status.error_code(), PAIN_ERR_ALREADY_EXISTS);
    request.set_path("/second");
    ASSERT_TRUE(apply(3).status.ok());
    FileID second;
    ASSERT_TRUE(common::from_proto(response.file_info().file_id(), &second).ok());
    EXPECT_EQ(second.local_seq(), 2);
    ASSERT_TRUE(_store->hdel("meta", "last_file_id").ok());
    request.set_path("/third");
    auto failure = apply(4);
    EXPECT_TRUE(failure.fatal);
    EXPECT_EQ(failure.status.error_code(), PAIN_ERR_INTERNAL);
    EXPECT_FALSE(_store->hexists("paths", "/third"));
    EXPECT_EQ(asura.load().error_code(), PAIN_ERR_INTERNAL);
    EXPECT_TRUE(asura.process(Asura::kOpVersion - 1, &request, &response, 4).fatal);
}

TEST_F(TestNamespace, SequenceExhaustionAndWrongPartitionFailClosed) {
    FileID id;
    ASSERT_TRUE(FileID::make(kKey.cluster_id, kKey.pool_id, kKey.partition_id, FileID::kMaxLocalSeq - 1, &id).ok());
    proto::FileID record;
    common::to_proto(id, &record);
    ASSERT_TRUE(_store->hset("meta", "last_file_id", record.SerializeAsString()).ok());
    auto txn = _store->begin_txn();
    Namespace ns(*txn, kKey);
    auto file = info();
    ASSERT_TRUE(ns.create("/last", &file).status.ok());
    ASSERT_TRUE(common::from_proto(file.file_id(), &id).ok());
    EXPECT_EQ(id.local_seq(), FileID::kMaxLocalSeq);
    EXPECT_EQ(id.partition_id(), kKey.partition_id);
    auto exhausted = ns.create("/overflow", &file);
    EXPECT_FALSE(exhausted.fatal);
    EXPECT_EQ(exhausted.status.error_code(), PAIN_ERR_RESOURCE_EXHAUSTED);
    EXPECT_EQ(ns.lookup("/overflow", &file).error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_TRUE(ns.lookup("/last", &file).ok());
    EXPECT_EQ(create(Namespace(*txn, {1, 2, 4}), "/elsewhere").error_code(), PAIN_ERR_INTERNAL);
    EXPECT_TRUE(Namespace(*txn, {1, 2, 4}).lookup("/last", &file).ok());
    EXPECT_EQ(file.file_id().value(), id.as_bytes());
    EXPECT_EQ(Namespace(*txn, {1, 3, 3}).lookup("/last", &file).error_code(), PAIN_ERR_INTERNAL);
}

TEST_F(TestNamespace, AllocatesAfterASealedTailAndNeverWrapsTheChunkIndex) {
    Asura asura(_store, kKey);
    ASSERT_TRUE(asura.load().ok());
    auto file = info();
    auto* sealed = file.add_chunk_infos();
    sealed->set_index(UINT32_MAX - 1);
    sealed->set_pg_id(1);
    sealed->set_pg_epoch(1);
    sealed->set_state(proto::CHUNK_STATE_SEALED);
    constexpr uint64_t kSize = 100;
    sealed->set_length(kSize);
    file.set_size(kSize);
    ASSERT_TRUE(Namespace(*_store, kKey).create("/wal", &file).status.ok());
    FileID id;
    ASSERT_TRUE(common::from_proto(file.file_id(), &id).ok());
    PlacementGroup pg{.id = sealed->pg_id(), .epoch = sealed->pg_epoch() + 1, .members = {}};
    for (size_t i = 0; i < pg.members.size(); ++i) {
        pg.members[i].set_oni_id(i + 1);
        pg.members[i].set_disk_index(UINT16_MAX);
    }
    mock::MockPlacementPolicy placement;
    EXPECT_CALL(placement, select_pg(id, ::testing::_))
        .WillOnce(::testing::DoAll(::testing::SetArgPointee<1>(pg), ::testing::Return(Status::OK())));

    proto::asura::store::NewChunkRequest op;
    op.set_last_chunk_index(sealed->index());
    proto::asura::store::NewChunkResponse response;
    proto::ChunkInfo result;
    EXPECT_EQ(asura.prepare_allocation(id, nullptr, &op, &result).error_code(), PAIN_ERR_UNAVAILABLE);
    ASSERT_TRUE(asura.prepare_allocation(id, &placement, &op, &result).ok());
    ASSERT_TRUE(asura.process(Asura::kOpVersion, &op, &response, 1).status.ok());
    EXPECT_EQ(response.chunk_info().index(), UINT32_MAX);
    EXPECT_EQ(response.chunk_info().pg_id(), pg.id);
    EXPECT_EQ(response.chunk_info().pg_epoch(), pg.epoch);
    EXPECT_EQ(response.chunk_info().offset(), kSize);
    ASSERT_TRUE(asura.prepare_allocation(id, nullptr, &op, &result).ok());
    EXPECT_FALSE(op.has_next());
    EXPECT_EQ(result.SerializeAsString(), response.chunk_info().SerializeAsString());
    proto::asura::store::SealAndNewChunkRequest seal;
    seal.set_last_chunk_index(UINT32_MAX);
    seal.set_last_chunk_size(0);
    EXPECT_EQ(asura.prepare_allocation(id, nullptr, &seal, &result).error_code(), PAIN_ERR_RESOURCE_EXHAUSTED);
}

TEST(Path, NormalizeBeforeRouting) {
    std::string path;
    for (const auto* input : {"/a/b/c", "/a/b/c/", "/a/b/c//", "/a/b//c", "//a/b///c/"}) {
        ASSERT_TRUE(common::normalize_path(input, &path).ok());
        EXPECT_EQ(path, "/a/b/c");
    }
    EXPECT_TRUE(common::normalize_path("///", &path).ok());
    EXPECT_EQ(path, "/");
    for (const auto* input : {"", "a/b", "/a/./b", "/a/../b"}) {
        EXPECT_EQ(common::normalize_path(input, &path).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    }
    EXPECT_EQ(common::normalize_path(std::string_view("/a\0b", 4), &path).error_code(), PAIN_ERR_INVALID_ARGUMENT);
}

} // namespace
} // namespace pain::asura
