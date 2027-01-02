#include <brpc/controller.h>
#include <butil/files/scoped_temp_dir.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <algorithm>
#include <fstream>
#include <set>
#include <thread>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include "common/object_id_util.h"
#include "oni/bank.h"
#include "oni/disks.h"
#include "oni/mem_store.h"
#include "oni/oni_service_impl.h"
#include "oni/test/chunk_id.h"

// NOLINTBEGIN(readability-magic-numbers)
namespace {
using namespace pain;
using namespace pain::oni;

class TestBank : public ::testing::Test {
protected:
    void SetUp() override {
        _store = Store::create("memory://");
        ASSERT_TRUE(_store != nullptr);
        _bank = std::make_unique<Bank>(_store, 1, 1);
    }

    void TearDown() override {
        _bank.reset();
        _store.reset();
    }

    StorePtr _store;
    std::unique_ptr<Bank> _bank;
};

TEST_F(TestBank, BasicCreateChunk) {
    ChunkOptions options{1};
    ChunkPtr chunk;

    auto status = _bank->create_chunk(options, test_chunk_id(), &chunk);
    ASSERT_TRUE(status.ok()) << "Failed to create chunk: " << status.error_str();
    ASSERT_TRUE(chunk != nullptr);
    ASSERT_EQ(chunk->state(), ChunkState::kOpen);
    ASSERT_EQ(chunk->size(), 0);
}

TEST_F(TestBank, StorageFailuresPreserveChunkAndReportCause) {
    struct FailingStore : MemStore {
        bool fail_writes = false;
        Future<Status> append(FileHandlePtr fh, uint64_t offset, IOBuf buf) override {
            if (!fail_writes) {
                return MemStore::append(std::move(fh), offset, std::move(buf));
            }
            return make_ready_future(Status(ENOSPC, "write failed"));
        }

        Future<Status> remove(const char*) override {
            return make_ready_future(Status(EIO, "unlink failed"));
        }
    };
    auto* store = new FailingStore;
    Bank bank(StorePtr(store), 1, 1);
    ChunkPtr chunk;
    ASSERT_TRUE(bank.create_chunk({1}, test_chunk_id(), &chunk).ok());
    store->fail_writes = true;
    IOBuf buf;
    buf.append("data");
    auto status = chunk->append(buf, 0);
    EXPECT_EQ(status.error_code(), PAIN_ERR_RESOURCE_EXHAUSTED);
    EXPECT_THAT(status.error_str(), testing::HasSubstr(fmt::format("errno={}", ENOSPC)));
    EXPECT_THAT(status.error_str(), testing::HasSubstr(chunk->chunk_id().to_string()));
    EXPECT_EQ(chunk->size(), 0);

    status = bank.remove_chunk(chunk->chunk_id());
    EXPECT_EQ(status.error_code(), PAIN_ERR_IO_ERROR);
    EXPECT_THAT(status.error_str(), testing::HasSubstr("unlink failed"));
    ChunkPtr existing;
    ASSERT_TRUE(bank.get_chunk(chunk->chunk_id(), &existing).ok());
    EXPECT_EQ(existing, chunk);
}

TEST_F(TestBank, CreateMultipleChunks) {
    ChunkOptions options{1};
    std::vector<ChunkPtr> chunks;

    // 创建多个chunk
    for (int i = 0; i < 5; ++i) {
        ChunkPtr chunk;
        auto status = _bank->create_chunk(options, test_chunk_id(i), &chunk);
        ASSERT_TRUE(status.ok()) << "Failed to create chunk " << i << ": " << status.error_str();
        ASSERT_TRUE(chunk != nullptr);
        chunks.push_back(chunk);
    }

    // 验证所有chunk都有不同的ID
    std::set<std::string> chunk_ids;
    std::vector<std::string> chunk_ids_str;
    for (const auto& chunk : chunks) {
        chunk_ids.insert(chunk->chunk_id().to_string());
        chunk_ids_str.push_back(chunk->chunk_id().to_string());
    }
    ASSERT_EQ(chunk_ids.size(), 5) << "All chunks should have unique IDs:" << fmt::format("{}", chunk_ids_str);
}

TEST_F(TestBank, GetChunkSuccess) {
    ChunkOptions options{1};
    ChunkPtr created_chunk;

    auto status = _bank->create_chunk(options, test_chunk_id(), &created_chunk);
    ASSERT_TRUE(status.ok());

    ChunkPtr retrieved_chunk;
    status = _bank->get_chunk(created_chunk->chunk_id(), &retrieved_chunk);
    ASSERT_TRUE(status.ok()) << "Failed to get chunk: " << status.error_str();
    ASSERT_TRUE(retrieved_chunk != nullptr);
    ASSERT_EQ(retrieved_chunk->chunk_id().to_string(), created_chunk->chunk_id().to_string());
    ASSERT_EQ(retrieved_chunk->state(), created_chunk->state());
}

TEST_F(TestBank, GetChunkNotFound) {
    auto non_existent_chunk_id = test_chunk_id();
    ChunkPtr chunk;

    auto status = _bank->get_chunk(non_existent_chunk_id, &chunk);
    ASSERT_FALSE(status.ok());
    ASSERT_EQ(status.error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_NE(status.error_str().find(non_existent_chunk_id.to_string()), std::string::npos);
}

TEST_F(TestBank, RemoveChunkSuccess) {
    ChunkOptions options{1};
    ChunkPtr chunk;

    auto status = _bank->create_chunk(options, test_chunk_id(), &chunk);
    ASSERT_TRUE(status.ok());

    auto chunk_id = chunk->chunk_id();
    status = _bank->remove_chunk(chunk_id);
    ASSERT_TRUE(status.ok()) << "Failed to remove chunk: " << status.error_str();

    // 验证chunk已被删除
    ChunkPtr retrieved_chunk;
    status = _bank->get_chunk(chunk_id, &retrieved_chunk);
    ASSERT_FALSE(status.ok());
    ASSERT_EQ(status.error_code(), PAIN_ERR_NOT_FOUND);
}

TEST_F(TestBank, RemoveChunkNotFound) {
    auto non_existent_chunk_id = test_chunk_id();

    auto status = _bank->remove_chunk(non_existent_chunk_id);
    ASSERT_FALSE(status.ok());
    ASSERT_EQ(status.error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_NE(status.error_str().find(non_existent_chunk_id.to_string()), std::string::npos);
}

TEST_F(TestBank, ListChunkEmpty) {
    std::vector<ChunkID> listed_chunk_ids;
    auto start_chunk_id = test_chunk_id();

    _bank->list_chunk(start_chunk_id, 10, [&listed_chunk_ids](ChunkID chunk_id) {
        listed_chunk_ids.push_back(chunk_id);
    });

    ASSERT_TRUE(listed_chunk_ids.empty()) << "Should not list any chunks when bank is empty";
}

TEST_F(TestBank, ListChunkWithLimit) {
    ChunkOptions options{1};
    std::vector<ChunkID> created_chunk_ids;

    // 创建10个chunk
    for (int i = 0; i < 10; ++i) {
        ChunkPtr chunk;
        auto status = _bank->create_chunk(options, test_chunk_id(i), &chunk);
        ASSERT_TRUE(status.ok());
        created_chunk_ids.push_back(chunk->chunk_id());
    }

    // 测试限制数量为5
    std::vector<ChunkID> listed_chunk_ids;
    ChunkID start_chunk_id = test_chunk_id();
    _bank->list_chunk(start_chunk_id, 5, [&listed_chunk_ids](ChunkID chunk_id) {
        listed_chunk_ids.push_back(chunk_id);
    });

    ASSERT_EQ(listed_chunk_ids.size(), 5) << "Should list exactly 5 chunks";
}

TEST_F(TestBank, ListChunkWithStartID) {
    ChunkOptions options{1};
    std::vector<ChunkID> created_chunk_ids;

    // 创建5个chunk
    for (int i = 0; i < 5; ++i) {
        ChunkPtr chunk;
        auto status = _bank->create_chunk(options, test_chunk_id(i), &chunk);
        ASSERT_TRUE(status.ok());
        created_chunk_ids.push_back(chunk->chunk_id());
    }

    // 排序ID以便测试
    std::sort(created_chunk_ids.begin(), created_chunk_ids.end());

    // 从第二个ID开始列出
    std::vector<ChunkID> listed_chunk_ids;
    _bank->list_chunk(created_chunk_ids[1], 10, [&listed_chunk_ids](ChunkID chunk_id) {
        listed_chunk_ids.push_back(chunk_id);
    });

    ASSERT_EQ(listed_chunk_ids.size(), 4) << "Should list 4 chunks starting from second ID";
    ASSERT_EQ(listed_chunk_ids[0].to_string(), created_chunk_ids[1].to_string())
        << "First listed ID should match start ID";
}

TEST_F(TestBank, LoadEmptyStore) {
    auto status = _bank->load();
    ASSERT_TRUE(status.ok()) << "Load should succeed even with empty store";
}

TEST_F(TestBank, ConcurrentOperations) {
    ChunkOptions options{1};
    constexpr int kNumThreads = 10;
    constexpr int kChunksPerThread = 5;
    std::vector<std::thread> threads;
    std::atomic<int> success_count{0};

    // 创建多个线程同时操作bank
    for (int i = 0; i < kNumThreads; ++i) {
        threads.emplace_back([this, &options, &success_count, i]() {
            for (int j = 0; j < kChunksPerThread; ++j) {
                ChunkPtr chunk;
                auto status = _bank->create_chunk(options, test_chunk_id(i * kChunksPerThread + j), &chunk);
                if (status.ok()) {
                    success_count++;

                    // 尝试获取刚创建的chunk
                    ChunkPtr retrieved_chunk;
                    status = _bank->get_chunk(chunk->chunk_id(), &retrieved_chunk);
                    if (status.ok()) {
                        ASSERT_EQ(retrieved_chunk->chunk_id().to_string(), chunk->chunk_id().to_string());
                    }
                }
            }
        });
    }

    // 等待所有线程完成
    for (auto& thread : threads) {
        thread.join();
    }

    ASSERT_EQ(success_count.load(), kNumThreads * kChunksPerThread) << "All chunk creations should succeed";
}

TEST_F(TestBank, ChunkStateTransitions) {
    ChunkOptions options{1};
    ChunkPtr chunk;

    auto status = _bank->create_chunk(options, test_chunk_id(), &chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(chunk->state(), ChunkState::kOpen);

    // 测试chunk的append操作
    IOBuf test_data;
    test_data.append("test data");
    status = chunk->append(test_data, 0);
    ASSERT_TRUE(status.ok()) << "Failed to append data: " << status.error_str();

    // 验证size已更新
    ASSERT_GT(chunk->size(), 0);
}

TEST_F(TestBank, RepeatedCreationPreservesDataAndRejectsWrongTarget) {
    const auto id = test_chunk_id();
    ChunkPtr first;
    ASSERT_TRUE(_bank->create_chunk({1}, id, &first).ok());
    IOBuf data;
    data.append("payload");
    ASSERT_TRUE(first->append(data, 0).ok());
    ChunkPtr second;
    EXPECT_EQ(_bank->create_chunk({2}, id, &second).error_code(), PAIN_ERR_STALE);
    EXPECT_EQ(_bank->create_chunk({1}, test_chunk_id(0, 2), &second).error_code(), PAIN_ERR_STALE);
    EXPECT_EQ(_bank->create_chunk({}, id, &second).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_EQ(_bank->create_chunk({1}, {}, &second).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    ASSERT_TRUE(_bank->create_chunk({1}, id, &second).ok());
    EXPECT_EQ(first, second);
    IOBuf read;
    ASSERT_TRUE(second->read(0, data.size(), &read).ok());
    EXPECT_EQ(read.to_string(), "payload");
}

TEST_F(TestBank, HeartbeatReportsIdentityAndLocalInventory) {
    MemoryDisks disks(1, 1);
    OniServiceImpl service(*_bank, disks);
    proto::oni::HeartbeatRequest request;
    proto::oni::HeartbeatResponse response;
    brpc::Controller controller;
    service.Heartbeat(&controller, &request, &response, nullptr);
    ASSERT_FALSE(controller.Failed());
    EXPECT_EQ(response.cluster_id(), 1);
    EXPECT_EQ(response.oni_id(), 1);
    EXPECT_TRUE(response.disks().empty());
    proto::oni::AddDiskRequest add;
    add.set_cluster_id(1);
    add.set_oni_id(1);
    add.add_disks()->set_index(2);
    add.add_disks()->set_index(0);
    proto::oni::AddDiskResponse added;
    service.AddDisk(&controller, &add, &added, nullptr);
    ASSERT_FALSE(controller.Failed());
    service.Heartbeat(&controller, &request, &response, nullptr);
    ASSERT_FALSE(controller.Failed());
    ASSERT_EQ(response.disks_size(), 2);
    EXPECT_EQ(response.disks(0).index(), 0);
    EXPECT_EQ(response.disks(1).index(), 2);
}

TEST_F(TestBank, RejectUnknownWireFormatsBeforeCreatingOrRemovingAReplica) {
    MemoryDisks disks(1, 1);
    OniServiceImpl service(*_bank, disks);
    proto::oni::CreateChunkRequest request;
    request.mutable_chunk_options()->set_oni_id(1);
    auto create = [&] {
        brpc::Controller controller;
        proto::oni::CreateChunkResponse response;
        service.CreateChunk(&controller, &request, &response, nullptr);
        return controller.ErrorCode();
    };
    EXPECT_EQ(create(), PAIN_ERR_INVALID_ARGUMENT);
    const auto id = test_chunk_id();
    auto* encoded = request.mutable_chunk_id();
    common::to_proto(id, encoded);
    encoded->set_version(kObjectIdVersion + 1);
    EXPECT_EQ(create(), PAIN_ERR_UNIMPLEMENTED);
    common::to_proto(id, encoded);
    encoded->mutable_value()->at(8) = 1;
    EXPECT_EQ(create(), PAIN_ERR_UNIMPLEMENTED);
    common::to_proto(id, encoded);
    encoded->mutable_value()->pop_back();
    EXPECT_EQ(create(), PAIN_ERR_INVALID_ARGUMENT);
    ChunkPtr replica;
    EXPECT_EQ(_bank->get_chunk(id, &replica).error_code(), PAIN_ERR_NOT_FOUND);

    common::to_proto(id, encoded);
    ASSERT_EQ(create(), PAIN_ERR_OK);
    auto* options = request.mutable_chunk_options();
    options->GetReflection()->MutableUnknownFields(options)->AddVarint(2, 1);
    EXPECT_EQ(create(), PAIN_ERR_UNIMPLEMENTED);

    brpc::Controller controller;
    proto::oni::RemoveChunkRequest remove;
    proto::oni::RemoveChunkResponse response;
    *remove.mutable_chunk_id() = *encoded;
    remove.mutable_chunk_id()->set_version(kObjectIdVersion + 1);
    service.RemoveChunk(&controller, &remove, &response, nullptr);
    EXPECT_EQ(controller.ErrorCode(), PAIN_ERR_UNIMPLEMENTED);
    EXPECT_TRUE(_bank->get_chunk(id, &replica).ok());
}

TEST_F(TestBank, ConcurrentRetriesCreateOneReplica) {
    std::array<ChunkPtr, 8> chunks;
    std::vector<std::thread> workers;
    for (auto& chunk : chunks) {
        workers.emplace_back([this, &chunk]() {
            ASSERT_TRUE(_bank->create_chunk({1}, test_chunk_id(), &chunk).ok());
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }
    for (const auto& chunk : chunks) {
        EXPECT_EQ(chunk, chunks.front());
    }
    EXPECT_TRUE(_bank->list_chunk({}, 0, [](ChunkID) {
        FAIL();
    }));
    int count = 0;
    EXPECT_FALSE(_bank->list_chunk({}, 1, [&](ChunkID) {
        ++count;
    }));
    EXPECT_EQ(count, 1);
}

TEST_F(TestBank, RecoversRawIdAndPayloadFromBothStores) {
    butil::ScopedTempDir directory;
    ASSERT_TRUE(directory.CreateUniqueTempDir());
    auto uri = "local://" + directory.path().value();
    const auto id = test_chunk_id(17);
    for (bool local : {false, true}) {
        {
            Bank bank(local ? Store::create(uri.c_str()) : _store, 1, 4);
            ChunkPtr chunk;
            ASSERT_TRUE(bank.create_chunk({4}, id, &chunk).ok());
            IOBuf data;
            data.append("payload");
            ASSERT_TRUE(chunk->append(data, 0).ok());
            EXPECT_EQ(chunk->size(), 7);
        }
        if (local) {
            std::ifstream in(directory.path().Append(id.to_string()).value(), std::ios::binary);
            const std::string record(std::istreambuf_iterator<char>{in}, {});
            EXPECT_EQ(record, std::string("\0\0\0\1\0\0\0\4", 8) + std::string(id.as_bytes()) + "payload");
        }
        auto store = local ? Store::create(uri.c_str()) : _store;
        Bank wrong_oni(store, 1, 5);
        EXPECT_EQ(wrong_oni.load().error_code(), PAIN_ERR_FAILED_PRECONDITION);
        Bank wrong_cluster(store, 2, 4);
        EXPECT_EQ(wrong_cluster.load().error_code(), PAIN_ERR_FAILED_PRECONDITION);
        Bank recovered(store, 1, 4);
        ASSERT_TRUE(recovered.load().ok());
        ChunkPtr chunk;
        ASSERT_TRUE(recovered.create_chunk({4}, id, &chunk).ok());
        EXPECT_EQ(chunk->state(), ChunkState::kSealed);
        EXPECT_EQ(chunk->size(), 7);
        uint64_t length = 0;
        ASSERT_TRUE(chunk->query_and_seal(&length).ok());
        EXPECT_EQ(length, 7);
        IOBuf result;
        ASSERT_TRUE(chunk->read(1, 5, &result).ok());
        EXPECT_EQ(result.to_string(), "ayloa");
        EXPECT_EQ(chunk->append(result, 7).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    }
}

TEST_F(TestBank, RecoveryRejectsDamagedOrMisnamedRecords) {
    butil::ScopedTempDir directory;
    ASSERT_TRUE(directory.CreateUniqueTempDir());
    auto uri = "local://" + directory.path().value();
    Bank bank(Store::create(uri.c_str()), 1, 1);
    const auto path = directory.path().Append(test_chunk_id().to_string()).value();
    std::ofstream(path) << "short";
    EXPECT_EQ(bank.load().error_code(), PAIN_ERR_IO_ERROR);
    std::ofstream(path) << std::string(32, 'x');
    EXPECT_EQ(bank.load().error_code(), PAIN_ERR_UNIMPLEMENTED);
    std::ofstream(path) << std::string("\0\0\0\1\0\0\0\1", 8) << test_chunk_id(1).as_bytes();
    EXPECT_EQ(bank.load().error_code(), PAIN_ERR_FAILED_PRECONDITION);
    ChunkPtr chunk;
    EXPECT_EQ(bank.get_chunk(test_chunk_id(), &chunk).error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_EQ(bank.create_chunk({1}, test_chunk_id(), &chunk).error_code(), PAIN_ERR_ALREADY_EXISTS);
}

TEST_F(TestBank, StoreIntegration) {
    ChunkOptions options{1};
    ChunkPtr chunk;

    // 创建chunk
    auto status = _bank->create_chunk(options, test_chunk_id(), &chunk);
    ASSERT_TRUE(status.ok());

    // 验证chunk被正确存储
    ChunkPtr retrieved_chunk;
    status = _bank->get_chunk(chunk->chunk_id(), &retrieved_chunk);
    ASSERT_TRUE(status.ok());
    ASSERT_EQ(retrieved_chunk->chunk_id().to_string(), chunk->chunk_id().to_string());

    // 删除chunk
    status = _bank->remove_chunk(chunk->chunk_id());
    ASSERT_TRUE(status.ok());

    // 验证chunk已被删除
    status = _bank->get_chunk(chunk->chunk_id(), &retrieved_chunk);
    ASSERT_FALSE(status.ok());
    ASSERT_EQ(status.error_code(), PAIN_ERR_NOT_FOUND);
}

TEST_F(TestBank, ErrorHandling) {
    // 测试空指针参数
    ChunkPtr* null_chunk_ptr = nullptr;
    ChunkOptions options{1};

    auto status = _bank->create_chunk(options, test_chunk_id(), null_chunk_ptr);
    EXPECT_EQ(status.error_code(), PAIN_ERR_INVALID_ARGUMENT);

    // 测试无效的ID
    auto invalid_chunk_id = test_chunk_id();
    ChunkPtr chunk;
    status = _bank->get_chunk(invalid_chunk_id, &chunk);
    ASSERT_FALSE(status.ok());
    ASSERT_EQ(status.error_code(), PAIN_ERR_NOT_FOUND);
}

} // namespace
// NOLINTEND(readability-magic-numbers)
