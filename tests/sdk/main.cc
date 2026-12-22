#include <pain/pain.h>
#include <memory>

int main() {
    pain::Controller controller;
    controller.set_timeout_us(100);
    controller.request_attachment().append("payload");
    if (controller.timeout_us() != 100 || controller.request_attachment().size() != 7) {
        return 1;
    }
    controller.SetFailed("file call failed");
    if (!controller.Failed() || controller.error_code() != pain::PAIN_ERR_UNKNOWN ||
        controller.ErrorText() != "file call failed") {
        return 4;
    }
    controller.Reset();
    if (controller.Failed() || controller.error_code() != pain::PAIN_ERR_OK || !controller.ErrorText().empty() ||
        !controller.request_attachment().empty()) {
        return 5;
    }
    pain::proto::AppendResponse response;
    response.set_offset(42);
    pain::proto::AppendResponse copy;
    if (!copy.ParseFromString(response.SerializeAsString()) || copy.offset() != 42) {
        return 2;
    }
    // Exercise the RPC client without connecting to a cluster.
    pain::FileSystem* fs = nullptr;
    auto status = pain::FileSystem::create("", &fs);
    std::unique_ptr<pain::FileSystem> guard(fs);
    constexpr pain::ErrorCode kExpected = pain::PAIN_ERR_INVALID_ARGUMENT;
    if (status.error_code() != kExpected || guard || pain::ErrorCode_descriptor()->full_name() != "pain.ErrorCode" ||
        pain::ErrorCode_Name(status.error_code()) != "PAIN_ERR_INVALID_ARGUMENT") {
        return 3;
    }
    return 0;
}
