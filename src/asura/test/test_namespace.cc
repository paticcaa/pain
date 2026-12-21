#include <gtest/gtest.h>
#include <pain/base/path.h>
#include <filesystem>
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
        common::to_proto(ObjectId::generate(1), result.mutable_file_id());
        result.set_type(type);
        return result;
    }

    std::string _data_path = "/tmp/test_namespace_XXXXXX";
    common::RocksdbStorePtr _store;
};

TEST_F(TestNamespace, LookupByFullPath) {
    auto txn = _store->begin_txn();
    Namespace ns(*txn);
    auto file = info();
    auto other = info();
    ASSERT_TRUE(ns.create("/a/b/c", file).ok());
    ASSERT_TRUE(ns.create("/x/b/c", other).ok());
    EXPECT_EQ(ns.create("/a/b/c", other).error_code(), PAIN_ERR_ALREADY_EXISTS);
    EXPECT_EQ(ns.create("/", info()).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    ASSERT_TRUE(txn->commit().ok());

    Namespace committed(*_store);
    proto::FileInfo result;
    ASSERT_TRUE(committed.lookup("/a/b/c", &result).ok());
    EXPECT_EQ(result.SerializeAsString(), file.SerializeAsString());
    ASSERT_TRUE(committed.lookup("/x/b/c", &result).ok());
    EXPECT_EQ(result.SerializeAsString(), other.SerializeAsString());
    EXPECT_EQ(committed.lookup("/a/b", &result).error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_EQ(committed.lookup("/a/b/c/d", &result).error_code(), PAIN_ERR_NOT_FOUND);
}

TEST_F(TestNamespace, MissingMetadataIsNotAMissingPath) {
    Namespace ns(*_store);
    auto file = info();
    ASSERT_TRUE(ns.create("/wal", file).ok());
    ASSERT_TRUE(_store->hdel("file_info", common::from_proto(file.file_id()).str()).ok());
    EXPECT_EQ(ns.lookup("/wal", &file).error_code(), PAIN_ERR_INTERNAL);
    EXPECT_EQ(ns.lookup("/missing", &file).error_code(), PAIN_ERR_NOT_FOUND);
}

TEST_F(TestNamespace, TransactionIsolation) {
    auto txn = _store->begin_txn();
    Namespace ns(*txn);
    ASSERT_TRUE(ns.create("/a/b", info()).ok());
    EXPECT_FALSE(ns.empty());
    EXPECT_TRUE(Namespace(*_store).empty());
    ASSERT_TRUE(txn->rollback().ok());
    EXPECT_TRUE(Namespace(*_store).empty());
}

TEST_F(TestNamespace, RemoveOnlyExactPath) {
    auto txn = _store->begin_txn();
    Namespace ns(*txn);
    ASSERT_TRUE(ns.create("/a", info(proto::FILE_TYPE_DIRECTORY)).ok());
    ASSERT_TRUE(ns.create("/a/b", info()).ok());
    ASSERT_TRUE(ns.remove("/a").ok());
    EXPECT_EQ(ns.remove("/a").error_code(), PAIN_ERR_NOT_FOUND);
    proto::FileInfo result;
    EXPECT_TRUE(ns.lookup("/a/b", &result).ok());
    ASSERT_TRUE(ns.remove("/a/b").ok());
    ASSERT_TRUE(txn->commit().ok());
    EXPECT_TRUE(Namespace(*_store).empty());
}

TEST_F(TestNamespace, PrefixScanUsesLexicographicOrder) {
    auto txn = _store->begin_txn();
    Namespace ns(*txn);
    ASSERT_TRUE(ns.create("/a/z", info()).ok());
    ASSERT_TRUE(ns.create("/a/b/deep", info()).ok());
    ASSERT_TRUE(ns.create("/a/b", info(proto::FILE_TYPE_DIRECTORY)).ok());
    ASSERT_TRUE(ns.create("/aa/c", info()).ok());
    auto file = info();
    ASSERT_TRUE(ns.create("/a/c", file).ok());
    google::protobuf::RepeatedPtrField<proto::DirEntry> entries;
    ASSERT_TRUE(ns.list("/a", &entries).ok());
    ASSERT_EQ(entries.size(), 3);
    ASSERT_TRUE(txn->commit().ok());
    entries.Clear();
    ASSERT_TRUE(Namespace(*_store).list("/a", &entries).ok());
    ASSERT_EQ(entries.size(), 3);
    EXPECT_EQ(entries[0].name(), "b");
    EXPECT_EQ(entries[0].type(), proto::FILE_TYPE_DIRECTORY);
    EXPECT_EQ(entries[1].name(), "c");
    EXPECT_EQ(entries[1].type(), proto::FILE_TYPE_FILE);
    EXPECT_EQ(entries[1].file_id().SerializeAsString(), file.file_id().SerializeAsString());
    EXPECT_EQ(entries[2].name(), "z");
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
