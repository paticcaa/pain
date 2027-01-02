#include <gtest/gtest.h>
#include "pain/base/scope_exit.h"
#include "pain/proto/asura.pb.h"
#include "asura/mock/mock_asura.h"
#include "asura/sdk/rpc_client.h"
#include "common/object_id_util.h"

namespace {

class TestAsura : public ::testing::Test {
public:
    pain::Status mkdir(const std::string& path, pain::proto::asura::MkdirResponse* response) {
        pain::proto::asura::MkdirRequest request;
        request.set_cluster_id(1);
        request.set_pool_id(1);
        request.set_partition_id(1);
        request.set_path(path);
        return pain::asura::call_rpc(
            _mock_asura.group().c_str(), &pain::proto::asura::AsuraService::Mkdir, &request, response);
    }

    pain::Status
    open(const std::string& path, pain::proto::asura::OpenMode mode, pain::proto::asura::OpenFileResponse* response) {
        pain::proto::asura::OpenFileRequest request;
        request.set_cluster_id(1);
        request.set_pool_id(1);
        request.set_partition_id(1);
        request.set_path(path);
        request.mutable_options()->set_mode(mode);
        return pain::asura::call_rpc(
            _mock_asura.group().c_str(), &pain::proto::asura::AsuraService::OpenFile, &request, response);
    }

    pain::Status readdir(const std::string& path, pain::proto::asura::ReadDirResponse* response) {
        pain::proto::asura::ReadDirRequest request;
        request.set_cluster_id(1);
        request.set_pool_id(1);
        request.set_partition_id(1);
        request.set_path(path);
        return pain::asura::call_rpc(
            _mock_asura.group().c_str(), &pain::proto::asura::AsuraService::ReadDir, &request, response);
    }

    void TearDown() override {
        if (::testing::Test::HasFailure()) {
            _mock_asura.do_not_remove_data_path();
        }
    }

protected:
    pain::asura::mock::MockAsura _mock_asura;
};

TEST_F(TestAsura, HeartbeatAndReplicaAssignment) {
    ASSERT_TRUE(_mock_asura.start().ok());
    std::string leader;
    ASSERT_TRUE(_mock_asura.wait_for_leader(&leader).ok());
    brpc::Channel channel;
    const auto& peers = _mock_asura.node_addrs();
    ASSERT_EQ(channel.Init(peers.front().c_str(), nullptr), 0);
    pain::proto::asura::AsuraService::Stub stub(&channel);
    pain::proto::asura::AssignReplicasRequest request;
    auto assign = [&] {
        brpc::Controller controller;
        pain::proto::asura::AssignReplicasResponse response;
        stub.AssignReplicas(&controller, &request, &response, nullptr);
        return controller.ErrorCode();
    };
    request.set_cluster_id(1);
    request.set_asura_id(1);
    EXPECT_EQ(assign(), pain::PAIN_ERR_INVALID_ARGUMENT);
    auto* partition = request.add_assignments();
    partition->set_cluster_id(1);
    partition->set_pool_id(1);
    partition->set_id(1);
    partition->set_group(_mock_asura.group());
    partition->mutable_peers()->Assign(peers.begin(), peers.end());
    EXPECT_EQ(assign(), 0);
    EXPECT_EQ(assign(), 0);
    request.set_asura_id(2);
    EXPECT_EQ(assign(), pain::PAIN_ERR_STALE);
    request.set_asura_id(1);
    request.set_cluster_id(2);
    EXPECT_EQ(assign(), pain::PAIN_ERR_STALE);
    request.set_cluster_id(1);
    partition->set_cluster_id(2);
    partition->set_group("2-1-1");
    EXPECT_EQ(assign(), pain::PAIN_ERR_INVALID_ARGUMENT);
    partition->set_cluster_id(1);
    partition->set_group(_mock_asura.group());
    partition->add_peers(peers.front());
    EXPECT_EQ(assign(), pain::PAIN_ERR_INVALID_ARGUMENT);
    partition->mutable_peers()->RemoveLast();
    partition->add_peers("invalid");
    EXPECT_EQ(assign(), pain::PAIN_ERR_INVALID_ARGUMENT);
    partition->mutable_peers()->RemoveLast();
    *request.add_assignments() = *partition;
    EXPECT_EQ(assign(), pain::PAIN_ERR_INVALID_ARGUMENT);
    request.mutable_assignments()->RemoveLast();
    partition->mutable_peers()->DeleteSubrange(0, 1);
    EXPECT_EQ(assign(), pain::PAIN_ERR_INVALID_ARGUMENT);

    brpc::Controller controller;
    pain::proto::asura::HeartbeatRequest heartbeat;
    pain::proto::asura::HeartbeatResponse report;
    stub.Heartbeat(&controller, &heartbeat, &report, nullptr);
    ASSERT_FALSE(controller.Failed()) << controller.ErrorText();
    EXPECT_EQ(report.cluster_id(), 1);
    EXPECT_EQ(report.asura_id(), 1);
    ASSERT_EQ(report.replicas_size(), 1);
    EXPECT_EQ(report.replicas(0).pool_id(), 1);
    EXPECT_EQ(report.replicas(0).partition_id(), 1);
    EXPECT_EQ(report.replicas(0).leader(), leader.starts_with(peers.front()));
}

TEST_F(TestAsura, Basic) {
    _mock_asura.start();
    SCOPE_EXIT {
        _mock_asura.stop();
    };
    std::string leader;
    auto status = _mock_asura.wait_for_leader(&leader);
    EXPECT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "leader: " << leader << std::endl;
    auto it = std::find_if(
        _mock_asura.node_addrs().begin(), _mock_asura.node_addrs().end(), [&leader](const std::string& addr) {
            return leader.find(addr) != std::string::npos;
        });
    EXPECT_NE(it, _mock_asura.node_addrs().end()) << "leader: " << leader;
}

TEST_F(TestAsura, StartTwoNodes) {
    _mock_asura.start(0);
    _mock_asura.start(1);

    SCOPE_EXIT {
        _mock_asura.stop(0);
        _mock_asura.stop(1);
    };
    std::string leader;
    auto status = _mock_asura.wait_for_leader(&leader);
    EXPECT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "leader: " << leader << std::endl;
    auto it = std::find_if(
        _mock_asura.node_addrs().begin(), _mock_asura.node_addrs().end(), [&leader](const std::string& addr) {
            return leader.find(addr) != std::string::npos;
        });
    EXPECT_NE(it, _mock_asura.node_addrs().end()) << "leader: " << leader;
}

TEST_F(TestAsura, CreateFile) {
    _mock_asura.start();
    SCOPE_EXIT {
        _mock_asura.stop();
    };
    std::string leader;
    auto status = _mock_asura.wait_for_leader(&leader);
    EXPECT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "leader: " << leader << std::endl;

    pain::proto::asura::OpenFileResponse response;
    status = open("/test.txt", pain::proto::asura::OPEN_MODE_CREATE, &response);

    EXPECT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "response: " << response.DebugString() << std::endl;
}

TEST_F(TestAsura, CreateDirectoryAndFile) {
    _mock_asura.start();
    SCOPE_EXIT {
        _mock_asura.stop();
    };
    std::string leader;
    auto status = _mock_asura.wait_for_leader(&leader);
    EXPECT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "leader: " << leader << std::endl;

    {
        pain::proto::asura::MkdirResponse mkdir_response;
        status = mkdir("/test", &mkdir_response);
        ASSERT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
        std::cout << "mkdir response: " << mkdir_response.DebugString() << std::endl;
    }

    pain::proto::FileInfo file_info;
    {
        pain::proto::asura::OpenFileResponse response;
        status = open("/test/test.txt", pain::proto::asura::OPEN_MODE_CREATE, &response);
        EXPECT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
        std::cout << "response: " << response.DebugString() << std::endl;
        file_info.Swap(response.mutable_file_info());
    }

    {
        pain::proto::asura::OpenFileResponse response;
        status = open("/test/test.txt", pain::proto::asura::OPEN_MODE_READ, &response);
        EXPECT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
        std::cout << "response: " << response.DebugString() << std::endl;
        EXPECT_EQ(response.file_info().file_id().value(), file_info.file_id().value());
    }
}

TEST_F(TestAsura, ReadDir) {
    _mock_asura.start();
    SCOPE_EXIT {
        _mock_asura.stop();
    };
    std::string leader;
    auto status = _mock_asura.wait_for_leader(&leader);
    EXPECT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "leader: " << leader << std::endl;

    pain::proto::asura::MkdirResponse mkdir_response;
    status = mkdir("/test", &mkdir_response);
    ASSERT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "mkdir response: " << mkdir_response.DebugString() << std::endl;

    for (int i = 0; i < 10; i++) { // NOLINT(readability-magic-numbers)
        pain::proto::asura::OpenFileResponse response;
        status = open(fmt::format("/test/test_file_{}.txt", i), pain::proto::asura::OPEN_MODE_CREATE, &response);
        ASSERT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
        std::cout << "response: " << response.DebugString() << std::endl;
    }

    for (int i = 0; i < 10; i++) { // NOLINT(readability-magic-numbers)
        pain::proto::asura::MkdirResponse response;
        status = mkdir(fmt::format("/test/test_dir_{}", i), &response);
        ASSERT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
        std::cout << "mkdir response: " << response.DebugString() << std::endl;
    }

    pain::proto::asura::ReadDirResponse readdir_response;
    status = readdir("/test", &readdir_response);
    ASSERT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "readdir response: " << readdir_response.DebugString() << std::endl;
    ASSERT_EQ(readdir_response.entries_size(), 20);
    for (int i = 0; i < 10; i++) { // NOLINT(readability-magic-numbers)
        EXPECT_EQ(readdir_response.entries(i + 10).name(), fmt::format("test_file_{}.txt", i));
        EXPECT_EQ(readdir_response.entries(i + 10).type(), pain::proto::FileType::FILE_TYPE_FILE);
    }
    for (int i = 0; i < 10; i++) { // NOLINT(readability-magic-numbers)
        EXPECT_EQ(readdir_response.entries(i).name(), fmt::format("test_dir_{}", i));
        EXPECT_EQ(readdir_response.entries(i).type(), pain::proto::FileType::FILE_TYPE_DIRECTORY);
    }
}

TEST_F(TestAsura, RestartBeforeFirstWrite) {
    ASSERT_TRUE(_mock_asura.start().ok());
    std::string leader;
    ASSERT_TRUE(_mock_asura.wait_for_leader(&leader).ok());
    ASSERT_TRUE(_mock_asura.snapshot().ok());
    _mock_asura.stop();
    ASSERT_TRUE(_mock_asura.start().ok());
    ASSERT_TRUE(_mock_asura.wait_for_leader(&leader).ok());
    pain::proto::asura::MkdirResponse response;
    ASSERT_TRUE(mkdir("/after-restart", &response).ok());
    EXPECT_TRUE(response.has_file_info());
}

TEST_F(TestAsura, Snapshot) {
    _mock_asura.start();
    SCOPE_EXIT {
        _mock_asura.stop();
    };
    std::string leader;
    auto status = _mock_asura.wait_for_leader(&leader);
    ASSERT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "leader: " << leader << std::endl;

    pain::proto::asura::MkdirResponse mkdir_response;
    status = mkdir("/test", &mkdir_response);
    ASSERT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "mkdir response: " << mkdir_response.DebugString() << std::endl;

    pain::proto::asura::OpenFileResponse response;
    status = open("/test/test.txt", pain::proto::asura::OPEN_MODE_CREATE, &response);
    ASSERT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "response: " << response.DebugString() << std::endl;

    status = _mock_asura.snapshot();
    ASSERT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "snapshot response: " << status.error_str() << "(" << status.error_code() << ")" << std::endl;

    // restart the asura
    _mock_asura.stop();
    status = _mock_asura.start();
    ASSERT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "start response: " << status.error_str() << "(" << status.error_code() << ")" << std::endl;

    status = _mock_asura.wait_for_leader(&leader);
    ASSERT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "leader: " << leader << std::endl;

    pain::proto::asura::ReadDirResponse readdir_response;
    status = readdir("/test", &readdir_response);
    ASSERT_TRUE(status.ok()) << status.error_str() << "(" << status.error_code() << ")";
    std::cout << "readdir response: " << readdir_response.DebugString() << std::endl;
    ASSERT_EQ(readdir_response.entries_size(), 1);
    EXPECT_EQ(readdir_response.entries(0).name(), "test.txt");
    EXPECT_EQ(readdir_response.entries(0).type(), pain::proto::FileType::FILE_TYPE_FILE);
}

TEST_F(TestAsura, DirectCreationAndReplay) {
    ASSERT_TRUE(_mock_asura.start().ok());
    std::string leader;
    ASSERT_TRUE(_mock_asura.wait_for_leader(&leader).ok());
    constexpr auto kPath = "/db/t042/wal";
    pain::proto::asura::OpenFileResponse created;
    ASSERT_TRUE(open(kPath, pain::proto::asura::OPEN_MODE_CREATE, &created).ok());
    pain::FileID id;
    ASSERT_TRUE(pain::common::from_proto(created.file_info().file_id(), &id).ok());
    EXPECT_EQ(id.partition_id(), 1);
    EXPECT_EQ(id.local_seq(), 1);
    pain::proto::asura::OpenFileResponse duplicate;
    EXPECT_EQ(open(kPath, pain::proto::asura::OPEN_MODE_CREATE, &duplicate).error_code(),
              pain::PAIN_ERR_ALREADY_EXISTS);
    _mock_asura.stop();
    ASSERT_TRUE(_mock_asura.start().ok());
    ASSERT_TRUE(_mock_asura.wait_for_leader(&leader).ok());
    pain::proto::asura::OpenFileResponse opened;
    ASSERT_TRUE(open(kPath, pain::proto::asura::OPEN_MODE_READ, &opened).ok());
    EXPECT_EQ(opened.file_info().SerializeAsString(), created.file_info().SerializeAsString());
    pain::proto::asura::RemoveFileRequest remove;
    remove.set_cluster_id(1);
    remove.set_pool_id(1);
    remove.set_partition_id(1);
    remove.set_path(kPath);
    pain::proto::asura::RemoveFileResponse removed;
    ASSERT_TRUE(pain::asura::call_rpc(
                    _mock_asura.group().c_str(), &pain::proto::asura::AsuraService::RemoveFile, &remove, &removed)
                    .ok());
    ASSERT_TRUE(_mock_asura.snapshot().ok());
    _mock_asura.stop();
    ASSERT_TRUE(_mock_asura.start().ok());
    ASSERT_TRUE(_mock_asura.wait_for_leader(&leader).ok());
    ASSERT_TRUE(open(kPath, pain::proto::asura::OPEN_MODE_CREATE, &opened).ok());
    ASSERT_TRUE(pain::common::from_proto(opened.file_info().file_id(), &id).ok());
    EXPECT_EQ(id.local_seq(), 2);
    pain::proto::asura::OpenFileResponse missing;
    EXPECT_EQ(open("/db", pain::proto::asura::OPEN_MODE_READ, &missing).error_code(), pain::PAIN_ERR_NOT_FOUND);
}

TEST_F(TestAsura, ChecksStorageOptionsBeforeCreatingAFile) {
    ASSERT_TRUE(_mock_asura.start().ok());
    std::string leader;
    ASSERT_TRUE(_mock_asura.wait_for_leader(&leader).ok());
    pain::proto::asura::OpenFileRequest request;
    request.set_cluster_id(1);
    request.set_pool_id(1);
    request.set_partition_id(1);
    request.set_path("/wal");
    pain::proto::asura::OpenFileResponse response;
    auto call = [&] {
        return pain::asura::call_rpc(
            _mock_asura.group().c_str(), &pain::proto::asura::AsuraService::OpenFile, &request, &response);
    };
    auto* options = request.mutable_options();
    options->set_failure_domain(pain::proto::asura::FAILURE_DOMAIN_AUTO);
    EXPECT_EQ(call().error_code(), pain::PAIN_ERR_INVALID_ARGUMENT);
    options->set_mode(pain::proto::asura::OPEN_MODE_CREATE);
    EXPECT_EQ(call().error_code(), pain::PAIN_ERR_UNIMPLEMENTED);
    options->clear_failure_domain();
    options->set_replicas(0);
    EXPECT_EQ(call().error_code(), pain::PAIN_ERR_INVALID_ARGUMENT);
    options->set_replicas(3);
    EXPECT_EQ(call().error_code(), pain::PAIN_ERR_UNIMPLEMENTED);
    options->Clear();
    EXPECT_EQ(call().error_code(), pain::PAIN_ERR_NOT_FOUND);
    options->set_mode(pain::proto::asura::OPEN_MODE_CREATE);
    ASSERT_TRUE(call().ok());
    pain::FileID id;
    ASSERT_TRUE(pain::common::from_proto(response.file_info().file_id(), &id).ok());
    EXPECT_EQ(id.local_seq(), 1);
    options->set_mode(pain::proto::asura::OPEN_MODE_APPEND);
    ASSERT_TRUE(call().ok());
    EXPECT_EQ(response.file_info().file_id().value(), id.as_bytes());
}

TEST_F(TestAsura, RejectUnassignedPartition) {
    ASSERT_TRUE(_mock_asura.start().ok());
    std::string leader;
    ASSERT_TRUE(_mock_asura.wait_for_leader(&leader).ok());
    pain::proto::asura::OpenFileRequest request;
    request.set_path("/test");
    request.set_cluster_id(1);
    request.set_pool_id(1);
    request.set_partition_id(2);
    pain::proto::asura::OpenFileResponse response;
    auto status = pain::asura::call_rpc(
        _mock_asura.group().c_str(), &pain::proto::asura::AsuraService::OpenFile, &request, &response);
    EXPECT_EQ(status.error_code(), pain::PAIN_ERR_NOT_FOUND);
}

TEST_F(TestAsura, RefreshesOnlyAfterLeaderRejection) {
    ASSERT_TRUE(_mock_asura.start().ok());
    std::string leader;
    ASSERT_TRUE(_mock_asura.wait_for_leader(&leader).ok());
    const auto& group = _mock_asura.group();
    const auto& addresses = _mock_asura.node_addrs();
    const auto follower = std::ranges::find_if(addresses, [&](const auto& address) {
        return braft::PeerId(address) != braft::PeerId(leader);
    });
    ASSERT_NE(follower, addresses.end());
    ASSERT_EQ(braft::rtb::update_leader(group, braft::PeerId(*follower)), 0);

    pain::proto::asura::OpenFileResponse file;
    ASSERT_TRUE(open("/wal", pain::proto::asura::OPEN_MODE_CREATE, &file).ok());
    ASSERT_TRUE(file.has_file_info());
    pain::proto::asura::NewChunkRequest request;
    *request.mutable_file_id() = file.file_info().file_id();
    request.set_last_chunk_index(-1);
    auto missing = open("/100%missing", pain::proto::asura::OPEN_MODE_READ, &file);
    EXPECT_EQ(missing.error_code(), pain::PAIN_ERR_NOT_FOUND);
    EXPECT_NE(missing.error_str().find("/100%missing"), std::string::npos);
    EXPECT_FALSE(file.has_file_info());

    // A server without a placement provider cannot invent replica locations.
    pain::proto::asura::NewChunkResponse response;
    response.mutable_chunk_info()->set_state(pain::proto::CHUNK_STATE_OPEN);
    auto status =
        pain::asura::call_rpc(group.c_str(), &pain::proto::asura::AsuraService::NewChunk, &request, &response);
    EXPECT_EQ(status.error_code(), pain::PAIN_ERR_UNAVAILABLE);
    EXPECT_FALSE(response.has_chunk_info());

    braft::PeerId cached;
    ASSERT_EQ(braft::rtb::select_leader(group, &cached), 0);
    EXPECT_EQ(cached, braft::PeerId(leader));
}

} // namespace
