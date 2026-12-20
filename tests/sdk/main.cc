#include <pain/pain.h>
#include <cerrno>
#include <memory>

int main() {
    pain::Controller controller;
    controller.set_timeout_us(100);
    controller.request_attachment().append("payload");
    if (controller.timeout_us() != 100 || controller.request_attachment().size() != 7) {
        return 1;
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
    return status.error_code() == EINVAL && !guard ? 0 : 3;
}
