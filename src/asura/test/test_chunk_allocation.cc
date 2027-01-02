#include <bthread/countdown_event.h>
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <thread>
#include "asura/mock/mock_asura.h"
#include "asura/mock/mock_placement_policy.h"
#include "asura/sdk/rpc_client.h"
#include "common/object_id_util.h"

namespace pain::asura {
namespace {
namespace rpc = proto::asura;
using rpc::AsuraService;
using ::testing::_;
using ::testing::Return;

constexpr uint32_t kFirstPg = 7;
constexpr uint32_t kSecondPg = 12;
constexpr uint64_t kFirstLength = 100;
constexpr uint64_t kSecondLength = 20;
constexpr int kTimeoutSeconds = 5;

PlacementGroup group(uint32_t id) {
    PlacementGroup pg{.id = id, .epoch = 1, .members = {}};
    for (size_t i = 0; i < pg.members.size(); ++i) {
        auto& member = pg.members[i];
        member.set_oni_id(id + i);
        member.set_disk_index(i);
    }
    return pg;
}

auto place(const PlacementGroup& pg) {
    return ::testing::DoAll(::testing::SetArgPointee<1>(pg), Return(Status::OK()));
}

class TestChunkAllocation : public ::testing::Test {
protected:
    void SetUp() override {
        ASSERT_TRUE(_cluster.start().ok());
        ASSERT_TRUE(_cluster.wait_for_leader(&_leader).ok());
        _file.set_cluster_id(1);
        _file.set_pool_id(1);
        _file.set_partition_id(1);
        _file.set_path("/wal");
        _file.mutable_options()->set_mode(rpc::OPEN_MODE_CREATE);
        ASSERT_TRUE(call(&AsuraService::OpenFile, _file, &_opened).ok());
        const auto& id = _opened.file_info().file_id();
        *_new.mutable_file_id() = id;
        _new.set_last_chunk_index(-1);
        *_check.mutable_file_id() = id;
        *_seal.mutable_file_id() = id;
        _file.mutable_options()->set_mode(rpc::OPEN_MODE_READ);
    }

    template <typename Method, typename Request, typename Response>
    Status call(Method method, const Request& request, Response* response) {
        return call_rpc(_cluster.group().c_str(), method, &request, response);
    }

    proto::FileInfo read_file() {
        rpc::OpenFileResponse response;
        EXPECT_TRUE(call(&AsuraService::OpenFile, _file, &response).ok());
        return response.file_info();
    }

    Status allocate() {
        return call(&AsuraService::NewChunk, _new, &_allocated);
    }

    Status check_in(uint32_t index) {
        _check.set_chunk_index(index);
        return call(&AsuraService::CheckInChunk, _check, &_checked);
    }

    Status rotate(uint32_t index, uint64_t length) {
        _seal.set_last_chunk_index(index);
        _seal.set_last_chunk_size(length);
        return call(&AsuraService::SealAndNewChunk, _seal, &_rotated);
    }

    void expect_chunk(const proto::ChunkInfo& chunk, uint32_t index, uint64_t offset, uint32_t pg_id) const {
        EXPECT_EQ(chunk.state(), proto::CHUNK_STATE_INIT);
        EXPECT_EQ(chunk.index(), index);
        EXPECT_EQ(chunk.offset(), offset);
        EXPECT_EQ(chunk.length(), 0);
        EXPECT_EQ(chunk.type(), proto::CHUNK_TYPE_NORMAL);
        EXPECT_EQ(chunk.config().replica_count(), 3);
        EXPECT_EQ(chunk.pg_id(), pg_id);
        auto pg = group(pg_id);
        EXPECT_EQ(chunk.pg_epoch(), pg.epoch);
        ASSERT_EQ(chunk.replicas_size(), 3);
        for (int i = 0; i < chunk.replicas_size(); ++i) {
            const auto& replica = chunk.replicas(i);
            ChunkID id;
            ASSERT_TRUE(common::from_proto(replica.chunk_id(), &id).ok());
            EXPECT_EQ(id.file_id().as_bytes(), _new.file_id().value());
            EXPECT_EQ(id.chunk_index(), index);
            EXPECT_EQ(id.pg_id(), pg_id);
            EXPECT_EQ(id.replica_index(), i);
            EXPECT_EQ(replica.location().oni_id(), pg.members[i].oni_id());
            EXPECT_EQ(replica.location().disk_index(), pg.members[i].disk_index());
        }
    }

    std::string _leader;
    rpc::OpenFileRequest _file;
    rpc::OpenFileResponse _opened;
    rpc::NewChunkRequest _new;
    rpc::NewChunkResponse _allocated;
    rpc::CheckInChunkRequest _check;
    rpc::CheckInChunkResponse _checked;
    rpc::SealAndNewChunkRequest _seal;
    rpc::SealAndNewChunkResponse _rotated;
    ::testing::StrictMock<mock::MockPlacementPolicy> _placement;
    mock::MockAsura _cluster{&_placement};
};

TEST_F(TestChunkAllocation, AllocatesChecksInAndRotatesOncePerTail) {
    EXPECT_CALL(_placement, select_pg(_, _))
        .WillOnce(place(group(kFirstPg)))
        .WillOnce(place(group(kSecondPg)))
        .WillOnce(place(group(kFirstPg)));
    ASSERT_TRUE(allocate().ok());
    auto first = _allocated.chunk_info();
    expect_chunk(first, 0, 0, kFirstPg);
    ASSERT_TRUE(allocate().ok());
    EXPECT_EQ(_allocated.chunk_info().SerializeAsString(), first.SerializeAsString());
    EXPECT_EQ(rotate(0, 1).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    EXPECT_EQ(check_in(1).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    ASSERT_TRUE(check_in(0).ok());
    first.set_state(proto::CHUNK_STATE_OPEN);
    EXPECT_EQ(_checked.chunk_info().SerializeAsString(), first.SerializeAsString());
    ASSERT_TRUE(check_in(0).ok());
    ASSERT_TRUE(allocate().ok());
    EXPECT_EQ(_allocated.chunk_info().SerializeAsString(), first.SerializeAsString());
    EXPECT_EQ(read_file().size(), 0);

    _new.set_last_chunk_index(0);
    EXPECT_EQ(allocate().error_code(), PAIN_ERR_FAILED_PRECONDITION);
    ASSERT_TRUE(rotate(0, kFirstLength).ok());
    expect_chunk(_rotated.chunk_info(), 1, kFirstLength, kSecondPg);
    EXPECT_EQ(check_in(0).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    EXPECT_EQ(rotate(0, kFirstLength + 1).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    ASSERT_TRUE(check_in(1).ok());
    ASSERT_TRUE(rotate(0, kFirstLength).ok());
    EXPECT_EQ(_rotated.chunk_info().SerializeAsString(), _checked.chunk_info().SerializeAsString());
    EXPECT_EQ(rotate(1, UINT64_MAX).error_code(), PAIN_ERR_RESOURCE_EXHAUSTED);
    ASSERT_TRUE(rotate(1, kSecondLength).ok());
    const auto last = _rotated.chunk_info();
    expect_chunk(last, 2, kFirstLength + kSecondLength, kFirstPg);
    EXPECT_EQ(rotate(0, kFirstLength).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    EXPECT_EQ(allocate().error_code(), PAIN_ERR_FAILED_PRECONDITION);
    _new.set_last_chunk_index(-1);
    EXPECT_EQ(allocate().error_code(), PAIN_ERR_FAILED_PRECONDITION);

    auto file = read_file();
    ASSERT_EQ(file.chunk_infos_size(), 3);
    EXPECT_EQ(file.size(), kFirstLength + kSecondLength);
    first.set_state(proto::CHUNK_STATE_SEALED);
    first.set_length(kFirstLength);
    EXPECT_EQ(file.chunk_infos(0).SerializeAsString(), first.SerializeAsString());
    EXPECT_EQ(file.chunk_infos(1).state(), proto::CHUNK_STATE_SEALED);
    EXPECT_EQ(file.chunk_infos(1).length(), kSecondLength);
    EXPECT_EQ(file.chunk_infos(2).SerializeAsString(), last.SerializeAsString());
}

TEST_F(TestChunkAllocation, RejectsInvalidReplicaLocations) {
    auto duplicate = group(kFirstPg);
    duplicate.members[1].set_oni_id(duplicate.members[0].oni_id());
    auto overflow = group(kFirstPg);
    overflow.members[0].set_disk_index(UINT16_MAX + 1);
    for (const auto& pg : {duplicate, overflow}) {
        EXPECT_CALL(_placement, select_pg(_, _)).WillOnce(place(pg));
        EXPECT_EQ(allocate().error_code(), PAIN_ERR_UNAVAILABLE);
    }
    EXPECT_EQ(read_file().chunk_infos_size(), 0);
}

TEST_F(TestChunkAllocation, FailedSelectionLeavesBothInitAndOpenTailsUntouched) {
    const Status unavailable(PAIN_ERR_UNAVAILABLE, "No writable PG");
    EXPECT_CALL(_placement, select_pg(_, _)).WillOnce(Return(unavailable)).WillOnce(place(group(kFirstPg)));
    EXPECT_EQ(allocate().error_code(), PAIN_ERR_UNAVAILABLE);
    EXPECT_EQ(read_file().chunk_infos_size(), 0);
    ASSERT_TRUE(allocate().ok());

    auto invalid = group(kFirstPg);
    invalid.id = 0;
    EXPECT_CALL(_placement, select_pg(_, _)).WillOnce(place(invalid)).WillOnce(place(group(kFirstPg)));
    auto before = read_file();
    EXPECT_EQ(rotate(0, 0).error_code(), PAIN_ERR_UNAVAILABLE);
    EXPECT_EQ(read_file().SerializeAsString(), before.SerializeAsString());
    ASSERT_TRUE(rotate(0, 0).ok());
    expect_chunk(_rotated.chunk_info(), 1, 0, kFirstPg);
    EXPECT_EQ(check_in(0).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    ASSERT_TRUE(check_in(1).ok());

    EXPECT_CALL(_placement, select_pg(_, _)).WillOnce(Return(unavailable)).WillOnce(place(group(kFirstPg)));
    before = read_file();
    EXPECT_EQ(rotate(1, kSecondLength).error_code(), PAIN_ERR_UNAVAILABLE);
    EXPECT_EQ(read_file().SerializeAsString(), before.SerializeAsString());
    ASSERT_TRUE(rotate(0, 0).ok());
    EXPECT_EQ(_rotated.chunk_info().SerializeAsString(), _checked.chunk_info().SerializeAsString());
    ASSERT_TRUE(rotate(1, 0).ok());
    expect_chunk(_rotated.chunk_info(), 2, 0, kFirstPg);
    EXPECT_EQ(read_file().size(), 0);
}

TEST_F(TestChunkAllocation, CheckInCanCommitWhileAbandoningAnInitTail) {
    EXPECT_CALL(_placement, select_pg(_, _)).WillOnce(place(group(kFirstPg)));
    ASSERT_TRUE(allocate().ok());
    bthread::CountdownEvent selecting;
    bthread::CountdownEvent checked;
    EXPECT_CALL(_placement, select_pg(_, _)).WillOnce([&](const FileID&, PlacementGroup* pg) {
        selecting.signal();
        EXPECT_EQ(checked.timed_wait(butil::seconds_from_now(kTimeoutSeconds)), 0);
        *pg = group(kSecondPg);
        return Status::OK();
    });
    std::jthread abandon([&] {
        EXPECT_TRUE(rotate(0, 0).ok());
    });
    EXPECT_EQ(selecting.timed_wait(butil::seconds_from_now(kTimeoutSeconds)), 0);
    EXPECT_TRUE(check_in(0).ok());
    checked.signal();
    abandon.join();
    auto file = read_file();
    ASSERT_EQ(file.chunk_infos_size(), 2);
    EXPECT_EQ(file.chunk_infos(0).state(), proto::CHUNK_STATE_SEALED);
    EXPECT_EQ(file.chunk_infos(0).length(), 0);
    expect_chunk(file.chunk_infos(1), 1, 0, kSecondPg);
}

TEST_F(TestChunkAllocation, ConcurrentPlansReturnTheCommittedSuccessor) {
    EXPECT_CALL(_placement, select_pg(_, _)).WillOnce(place(group(kFirstPg)));
    ASSERT_TRUE(allocate().ok());
    ASSERT_TRUE(check_in(0).ok());
    bthread::CountdownEvent both(2);
    std::atomic<uint32_t> candidate = kSecondPg;
    EXPECT_CALL(_placement, select_pg(_, _)).Times(2).WillRepeatedly([&](const FileID&, PlacementGroup* pg) {
        *pg = group(candidate++);
        both.signal();
        EXPECT_EQ(both.timed_wait(butil::seconds_from_now(kTimeoutSeconds)), 0);
        return Status::OK();
    });
    _seal.set_last_chunk_index(0);
    _seal.set_last_chunk_size(kFirstLength);
    rpc::SealAndNewChunkResponse other;
    std::jthread retry([&] {
        EXPECT_TRUE(call(&AsuraService::SealAndNewChunk, _seal, &other).ok());
    });
    EXPECT_TRUE(call(&AsuraService::SealAndNewChunk, _seal, &_rotated).ok());
    retry.join();
    EXPECT_EQ(other.SerializeAsString(), _rotated.SerializeAsString());
    auto file = read_file();
    ASSERT_EQ(file.chunk_infos_size(), 2);
    EXPECT_EQ(file.size(), kFirstLength);
    EXPECT_EQ(file.chunk_infos(1).SerializeAsString(), other.chunk_info().SerializeAsString());
}

TEST_F(TestChunkAllocation, ReplaysSamePgRotationAfterLeaderChangeAndSnapshot) {
    EXPECT_CALL(_placement, select_pg(_, _)).Times(2).WillRepeatedly(place(group(kFirstPg)));
    ASSERT_TRUE(allocate().ok());
    ASSERT_TRUE(check_in(0).ok());
    ASSERT_TRUE(_cluster.snapshot().ok());
    ASSERT_TRUE(rotate(0, kFirstLength).ok());
    auto committed = read_file();
    auto successor = _rotated.chunk_info();
    expect_chunk(successor, 1, kFirstLength, kFirstPg);

    const auto& addresses = _cluster.node_addrs();
    auto it = std::ranges::find_if(addresses, [&](const auto& addr) {
        return braft::PeerId(addr) == braft::PeerId(_leader);
    });
    ASSERT_NE(it, addresses.end());
    _cluster.stop(it - addresses.begin());
    ASSERT_TRUE(_cluster.wait_for_leader(&_leader).ok());
    ASSERT_TRUE(rotate(0, kFirstLength).ok());
    EXPECT_EQ(_rotated.chunk_info().SerializeAsString(), successor.SerializeAsString());
    EXPECT_EQ(read_file().SerializeAsString(), committed.SerializeAsString());

    // Force recovery from the snapshot and the subsequent rotation log entry.
    _cluster.stop();
    for (size_t i = 0; i < addresses.size(); ++i) {
        auto base = std::filesystem::path(_cluster.data_path(i)) / _cluster.group();
        std::filesystem::rename(base / "db", base / "saved");
    }
    ASSERT_TRUE(_cluster.start().ok());
    ASSERT_TRUE(_cluster.wait_for_leader(&_leader).ok());
    EXPECT_EQ(read_file().SerializeAsString(), committed.SerializeAsString());
    ASSERT_TRUE(rotate(0, kFirstLength).ok());
    EXPECT_EQ(_rotated.chunk_info().SerializeAsString(), successor.SerializeAsString());
    ASSERT_TRUE(check_in(1).ok());
    ASSERT_TRUE(rotate(0, kFirstLength).ok());
    EXPECT_EQ(_rotated.chunk_info().state(), proto::CHUNK_STATE_OPEN);
}

TEST_F(TestChunkAllocation, RejectsInvalidTailIndicesAndStaleFileIdentity) {
    EXPECT_CALL(_placement, select_pg(_, _)).WillOnce(place(group(kFirstPg)));
    _new.set_last_chunk_index(-2);
    EXPECT_EQ(allocate().error_code(), PAIN_ERR_INVALID_ARGUMENT);
    _new.set_last_chunk_index(static_cast<int64_t>(UINT32_MAX) + 1);
    EXPECT_EQ(allocate().error_code(), PAIN_ERR_INVALID_ARGUMENT);
    _new.set_last_chunk_index(0);
    EXPECT_EQ(allocate().error_code(), PAIN_ERR_FAILED_PRECONDITION);
    EXPECT_EQ(check_in(0).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    EXPECT_EQ(rotate(0, 0).error_code(), PAIN_ERR_FAILED_PRECONDITION);
    _new.set_last_chunk_index(-1);
    ASSERT_TRUE(allocate().ok());

    rpc::RemoveFileRequest remove;
    remove.set_cluster_id(1);
    remove.set_pool_id(1);
    remove.set_partition_id(1);
    remove.set_path(_file.path());
    rpc::RemoveFileResponse removed;
    ASSERT_TRUE(call(&AsuraService::RemoveFile, remove, &removed).ok());
    _file.mutable_options()->set_mode(rpc::OPEN_MODE_CREATE);
    ASSERT_TRUE(call(&AsuraService::OpenFile, _file, &_opened).ok());
    EXPECT_EQ(allocate().error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_EQ(check_in(0).error_code(), PAIN_ERR_NOT_FOUND);
    EXPECT_EQ(rotate(0, 0).error_code(), PAIN_ERR_NOT_FOUND);

    rpc::MkdirRequest mkdir;
    mkdir.set_cluster_id(1);
    mkdir.set_pool_id(1);
    mkdir.set_partition_id(1);
    mkdir.set_path("/dir");
    rpc::MkdirResponse dir;
    ASSERT_TRUE(call(&AsuraService::Mkdir, mkdir, &dir).ok());
    *_new.mutable_file_id() = dir.file_info().file_id();
    EXPECT_EQ(allocate().error_code(), PAIN_ERR_FAILED_PRECONDITION);
    _new.mutable_file_id()->set_value("truncated");
    EXPECT_EQ(allocate().error_code(), PAIN_ERR_INVALID_ARGUMENT);
}

} // namespace
} // namespace pain::asura
