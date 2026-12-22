#include <braft/route_table.h>
#include <brpc/closure_guard.h>
#include <gmock/gmock.h>
#include <pain/base/chunk_id.h>
#include <pain/base/scope_exit.h>
#include <pain/pain.h>
#include <pain/proto/asura.pb.h>
#include <pain/proto/yama.pb.h>
#include "common/cluster/server.h"

namespace pain {
namespace {

TEST(OpenOptions, RejectsInvalidOptionsBeforeRouting) {
    Pool pool(proto::yama::Pool{});
    FileStream* file = nullptr;
    auto reject = [&](const OpenOptions& options) {
        EXPECT_EQ(pool.open("/file", options, &file).error_code(), PAIN_ERR_INVALID_ARGUMENT);
        EXPECT_EQ(file, nullptr);
    };
    reject({.mode = static_cast<OpenMode>(-1)});
    reject({.mode = OpenMode::kCreate, .failure_domain = static_cast<FailureDomain>(-1)});
    for (auto mode : {OpenMode::kRead, OpenMode::kAppend}) {
        reject({.mode = mode, .redundancy = Replication{1}});
        reject({.mode = mode, .failure_domain = FailureDomain::kAuto});
    }
    reject({.mode = OpenMode::kCreate, .redundancy = Replication{0}});
    reject({.mode = OpenMode::kCreate, .redundancy = Replication{ChunkID::kMaxReplicas + 1}});
    for (auto ec : {ErasureCoding{0, 1},
                    ErasureCoding{1, 0},
                    ErasureCoding{ChunkID::kMaxReplicas, 1},
                    ErasureCoding{UINT32_MAX, 2}}) {
        reject({.mode = OpenMode::kCreate, .redundancy = ec});
    }
}

TEST(OpenOptions, ForwardsOnlyTheRequestedOptions) {
    struct Service : proto::asura::AsuraService {
        MOCK_METHOD(void, observe, (const proto::asura::OpenOptions&));
        void OpenFile(google::protobuf::RpcController* controller,
                      const proto::asura::OpenFileRequest* request,
                      proto::asura::OpenFileResponse*,
                      google::protobuf::Closure* done) override {
            brpc::ClosureGuard guard(done);
            observe(request->options());
            static_cast<brpc::Controller*>(controller)->SetFailed(PAIN_ERR_UNIMPLEMENTED, "Mock placement");
        }
    } service;
    brpc::Server server;
    ASSERT_EQ(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_TRUE(common::start_server(server, "127.0.0.1:0", -1).ok());
    constexpr auto kGroup = "test-open-options";
    SCOPE_EXIT {
        braft::rtb::remove_group(kGroup);
        server.Stop(0);
        server.Join();
    };
    auto address = server.listen_address();
    ASSERT_EQ(braft::rtb::update_configuration(kGroup, butil::endpoint2str(address).c_str()), 0);
    ASSERT_EQ(braft::rtb::update_leader(kGroup, braft::PeerId(address)), 0);
    proto::yama::Pool routes;
    routes.add_partitions()->set_group(kGroup);
    Pool pool(std::move(routes));
    auto send = [&](const OpenOptions& options, auto check) {
        EXPECT_CALL(service, observe).WillOnce(check);
        FileStream* file = nullptr;
        EXPECT_EQ(pool.open("/file", options, &file).error_code(), PAIN_ERR_UNIMPLEMENTED);
        EXPECT_EQ(file, nullptr);
    };
    send({}, [](const auto& o) {
        EXPECT_EQ(o.mode(), proto::asura::OPEN_MODE_READ);
        EXPECT_EQ(o.redundancy_case(), proto::asura::OpenOptions::REDUNDANCY_NOT_SET);
        EXPECT_FALSE(o.has_failure_domain());
    });
    send({.mode = OpenMode::kAppend}, [](const auto& o) {
        EXPECT_EQ(o.mode(), proto::asura::OPEN_MODE_APPEND);
    });
    send({.mode = OpenMode::kCreate, .redundancy = Replication{ChunkID::kMaxReplicas}}, [](const auto& o) {
        EXPECT_EQ(o.mode(), proto::asura::OPEN_MODE_CREATE);
        EXPECT_EQ(o.replicas(), ChunkID::kMaxReplicas);
        EXPECT_FALSE(o.has_failure_domain());
    });
    send({.mode = OpenMode::kCreate, .failure_domain = FailureDomain::kAuto}, [](const auto& o) {
        EXPECT_EQ(o.redundancy_case(), proto::asura::OpenOptions::REDUNDANCY_NOT_SET);
        EXPECT_TRUE(o.has_failure_domain());
        EXPECT_EQ(o.failure_domain(), proto::asura::FAILURE_DOMAIN_AUTO);
    });
    send({.mode = OpenMode::kCreate, .redundancy = Replication{3}, .failure_domain = FailureDomain::kRack},
         [](const auto& o) {
             EXPECT_EQ(o.replicas(), 3);
             EXPECT_EQ(o.failure_domain(), proto::asura::FAILURE_DOMAIN_RACK);
         });
    send({.mode = OpenMode::kCreate,
          .redundancy = ErasureCoding{ChunkID::kMaxReplicas - 1, 1},
          .failure_domain = FailureDomain::kHost},
         [](const auto& o) {
             EXPECT_EQ(o.erasure_coding().k(), ChunkID::kMaxReplicas - 1);
             EXPECT_EQ(o.erasure_coding().m(), 1);
             EXPECT_EQ(o.failure_domain(), proto::asura::FAILURE_DOMAIN_HOST);
         });
}

} // namespace
} // namespace pain
