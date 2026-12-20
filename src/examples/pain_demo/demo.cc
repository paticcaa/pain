#include <gflags/gflags.h>
#include <pain/base/plog.h>
#include <pain/base/scope_exit.h>
#include <pain/base/tracer.h>
#include <pain/pain.h>
#include <iostream>
#include <memory>
#include <spdlog/spdlog.h>

DEFINE_string(pain_demo_filesystem, "127.0.0.1:8201", "RootServer endpoint or discovery URI");
DEFINE_string(pain_demo_pool, "default", "Existing pool name");
DEFINE_string(pain_demo_path, "/hello.txt", "Absolute stream path");
DEFINE_bool(pain_demo_create, true, "Create a stream and call Append, or open an existing stream read-only");

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    spdlog::set_level(spdlog::level::debug);

    //! [tracing]
    pain::init_tracer("pain_demo");
    SCOPE_EXIT {
        PLOG_WARN(("desc", "pain_demo exit"));
        pain::cleanup_tracer();
    };
    //! [tracing]

    //! [open-stream]
    pain::FileSystem* fs = nullptr;
    auto status = pain::FileSystem::create(FLAGS_pain_demo_filesystem.c_str(), &fs);
    if (!status.ok()) {
        std::cerr << "create filesystem failed: " << status.error_str() << std::endl;
        return 1;
    }
    std::unique_ptr<pain::FileSystem> fs_guard(fs);
    pain::Pool* pool = nullptr;
    status = fs->open_pool(FLAGS_pain_demo_pool.c_str(), &pool);
    if (!status.ok()) {
        std::cerr << "open pool failed: " << status.error_str() << std::endl;
        return 1;
    }
    std::unique_ptr<pain::Pool> pool_guard(pool);
    pain::FileStream* file = nullptr;
    status = pool->open(FLAGS_pain_demo_path.c_str(), FLAGS_pain_demo_create ? O_CREAT | O_WRONLY : O_RDONLY, &file);
    if (!status.ok()) {
        std::cerr << "open file failed: " << status.error_str() << std::endl;
        return 1;
    }
    std::unique_ptr<pain::FileStream> file_guard(file);
    std::cout << "opened " << FLAGS_pain_demo_pool << " " << FLAGS_pain_demo_path << std::endl;
    //! [open-stream]
    if (!FLAGS_pain_demo_create) {
        return 0;
    }

    pain::proto::FileService::Stub stub(file);
    pain::Controller cntl;
    pain::proto::AppendRequest request;
    pain::proto::AppendResponse response;
    cntl.request_attachment().append("hello world");
    stub.Append(&cntl, &request, &response, nullptr);
    if (cntl.Failed()) {
        file->close();
        std::cerr << "append failed: " << cntl.ErrorText() << std::endl;
        return 1;
    }
    std::cout << "append success, offset: " << response.offset() << std::endl;
    file->close();
    return 0;
}
