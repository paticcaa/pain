#include <gtest/gtest.h>
#include <pain/pain.h>
#include <string_view>
#include "pain/file_stream_impl.h"

namespace pain {
namespace {

TEST(ControllerTest, ReportsFailureAndResetsForReuse) {
    Controller controller;
    EXPECT_FALSE(controller.Failed());
    EXPECT_EQ(controller.error_code(), 0);
    EXPECT_TRUE(controller.ErrorText().empty());
    constexpr int kTimeoutUs = 100;
    controller.set_timeout_us(kTimeoutUs);
    EXPECT_EQ(controller.timeout_us(), kTimeoutUs);
    controller.set_direct_io(false);
    controller.request_attachment().append("request");
    controller.response_attachment().append("response");
    controller.SetFailed("100% failed");
    EXPECT_TRUE(controller.Failed());
    EXPECT_EQ(controller.error_code(), PAIN_ERR_UNKNOWN);
    EXPECT_EQ(controller.ErrorText(), "100% failed");

    controller.Reset();
    EXPECT_FALSE(controller.Failed());
    EXPECT_EQ(controller.error_code(), 0);
    EXPECT_TRUE(controller.ErrorText().empty());
    EXPECT_TRUE(controller.request_attachment().empty());
    EXPECT_TRUE(controller.response_attachment().empty());
    EXPECT_EQ(controller.timeout_us(), 0);
    EXPECT_TRUE(controller.direct_io());
}

TEST(ControllerTest, RetainsOriginalStatus) {
    Controller controller;
    for (int code : {-1, 1008, 29999}) {
        controller.set_status(Status(code, "upstream failure"));
        EXPECT_TRUE(controller.Failed());
        EXPECT_EQ(controller.error_code(), code);
        EXPECT_EQ(controller.ErrorText(), "upstream failure");
    }
    controller.set_status(Status::OK());
    EXPECT_FALSE(controller.Failed());
    EXPECT_EQ(controller.error_code(), 0);
    EXPECT_TRUE(controller.ErrorText().empty());
}

TEST(ControllerTest, UnimplementedFileOperationsFail) {
    FileStream stream;
    stream._impl = new FileStreamImpl();
    proto::FileService::Stub stub(&stream);
    Controller controller;
    proto::AppendRequest append;
    proto::AppendResponse appended;
    constexpr std::string_view kPayload = "payload";
    controller.request_attachment().append(kPayload.data(), kPayload.size());
    stub.Append(&controller, &append, &appended, nullptr);
    EXPECT_TRUE(controller.Failed());
    EXPECT_EQ(controller.error_code(), PAIN_ERR_UNIMPLEMENTED);
    EXPECT_FALSE(controller.ErrorText().empty());

    controller.Reset();
    proto::ReadRequest read;
    proto::ReadResponse data;
    read.set_length(kPayload.size());
    stub.Read(&controller, &read, &data, nullptr);
    EXPECT_TRUE(controller.Failed());
    EXPECT_EQ(controller.error_code(), PAIN_ERR_UNIMPLEMENTED);
    EXPECT_TRUE(controller.response_attachment().empty());
}

} // namespace
} // namespace pain
