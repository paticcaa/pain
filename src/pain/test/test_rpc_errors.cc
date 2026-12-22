#include <brpc/closure_guard.h>
#include <brpc/errno.pb.h>
#include <bthread/countdown_event.h>
#include <gmock/gmock.h>
#include <pain/base/scope_exit.h>
#include <pain/pain.h>
#include <pain/proto/asura.pb.h>
#include <pain/proto/yama.pb.h>
#include <atomic>
#include "asura/sdk/rpc_client.h"
#include "common/cluster/server.h"
#include "common/rpc_status.h"

namespace pain {
namespace {

TEST(RpcErrors, ClassifiesTheEntireReservedRange) {
    constexpr int kFirst = 20000;
    constexpr int kLast = 29999;
    EXPECT_FALSE(common::is_pain_error(-1));
    EXPECT_FALSE(common::is_pain_error(PAIN_ERR_OK));
    EXPECT_FALSE(common::is_pain_error(brpc::ERPCTIMEDOUT));
    EXPECT_FALSE(common::is_pain_error(kFirst - 1));
    EXPECT_TRUE(common::is_pain_error(kFirst));
    EXPECT_TRUE(common::is_pain_error(kLast));
    EXPECT_FALSE(common::is_pain_error(kLast + 1));
}

TEST(RpcErrors, WaitingForPlacementAndCallingYamaHaveDifferentTimeouts) {
    struct Service : proto::yama::YamaService {
        void CreatePool(google::protobuf::RpcController*,
                        const proto::yama::CreatePoolRequest*,
                        proto::yama::CreatePoolResponse* response,
                        google::protobuf::Closure* done) override {
            brpc::ClosureGuard guard(done);
            response->mutable_pool()->set_id(1);
        }
        void GetPool(google::protobuf::RpcController* controller,
                     const proto::yama::GetPoolRequest* request,
                     proto::yama::GetPoolResponse* response,
                     google::protobuf::Closure* done) override {
            brpc::ClosureGuard guard(done);
            if (request->name() == "replaced") {
                response->mutable_pool()->set_id(2);
                return;
            }
            static_cast<brpc::Controller*>(controller)->SetFailed(brpc::ERPCTIMEDOUT, "GetPool RPC timeout");
        }
    } service;
    brpc::Server server;
    ASSERT_EQ(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_TRUE(common::start_server(server, "127.0.0.1:0", -1).ok());
    SCOPE_EXIT {
        server.Stop(0);
        server.Join();
    };
    FileSystem* raw = nullptr;
    ASSERT_TRUE(FileSystem::create(butil::endpoint2str(server.listen_address()).c_str(), &raw).ok());
    std::unique_ptr<FileSystem> fs(raw);
    Pool* pool = nullptr;
    auto status = fs->create_pool("slow", &pool);
    EXPECT_EQ(status.error_code(), brpc::ERPCTIMEDOUT);
    EXPECT_THAT(status.error_str(), testing::HasSubstr("GetPool RPC timeout"));
    EXPECT_EQ(pool, nullptr);
    EXPECT_EQ(fs->create_pool("replaced", &pool).error_code(), PAIN_ERR_STALE);
    EXPECT_EQ(pool, nullptr);

    proto::yama::Pool waiting;
    waiting.set_id(1);
    status = fs->wait_for_pool("pending", waiting, std::chrono::steady_clock::now());
    EXPECT_EQ(status.error_code(), PAIN_ERR_TIMEOUT);
    EXPECT_THAT(status.error_str(), testing::HasSubstr("pending"));
}

TEST(RpcErrors, PreservesUnknownCodesAndNeverReplaysAmbiguousWrites) {
    struct Service : proto::asura::AsuraService {
        std::atomic<int> calls{0};
        bthread::CountdownEvent finish;
        void OpenFile(google::protobuf::RpcController* controller,
                      const proto::asura::OpenFileRequest* request,
                      proto::asura::OpenFileResponse*,
                      google::protobuf::Closure* done) override {
            brpc::ClosureGuard guard(done);
            ++calls;
            if (request->path() == "/unknown") {
                constexpr int kUnknownCode = 29999;
                static_cast<brpc::Controller*>(controller)->SetFailed(kUnknownCode, "100%% complete");
                return;
            }
            // Hold the response until the client's own deadline has passed.
            finish.wait();
        }
    } service;
    brpc::Server server;
    ASSERT_EQ(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_TRUE(common::start_server(server, "127.0.0.1:0", -1).ok());
    constexpr auto kGroup = "test-ambiguous-write";
    SCOPE_EXIT {
        service.finish.signal();
        braft::rtb::remove_group(kGroup);
        server.Stop(0);
        server.Join();
    };
    const auto address = server.listen_address();
    ASSERT_EQ(braft::rtb::update_configuration(kGroup, butil::endpoint2str(address).c_str()), 0);
    ASSERT_EQ(braft::rtb::update_leader(kGroup, braft::PeerId(address)), 0);
    proto::asura::OpenFileRequest request;
    request.mutable_options()->set_mode(proto::asura::OPEN_MODE_CREATE);
    proto::asura::OpenFileResponse response;
    const auto open = [&](const char* path, int timeout_ms = asura::kDefaultTimeoutMs) {
        request.set_path(path);
        return asura::call_rpc(kGroup, &proto::asura::AsuraService::OpenFile, &request, &response, timeout_ms);
    };
    auto status = open("/unknown");
    EXPECT_EQ(status.error_code(), 29999);
    EXPECT_THAT(status.error_str(), testing::HasSubstr("100% complete"));
    EXPECT_EQ(service.calls, 1);
    braft::PeerId cached;
    ASSERT_EQ(braft::rtb::select_leader(kGroup, &cached), 0);
    EXPECT_EQ(cached, braft::PeerId(address));
    constexpr int kTimeoutMs = 500;
    EXPECT_EQ(open("/timeout", kTimeoutMs).error_code(), brpc::ERPCTIMEDOUT);
    EXPECT_EQ(service.calls, 2);
    EXPECT_NE(braft::rtb::select_leader(kGroup, &cached), 0);
}

} // namespace
} // namespace pain
