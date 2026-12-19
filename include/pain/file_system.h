#pragma once

#include <pain/pool.h>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace brpc {
class Channel;
}

namespace pain {

struct PoolOptions {
    // Unspecified values use the RootServer defaults.
    std::optional<uint32_t> replica_count;
    std::vector<std::string> split_keys;
};

/**
 * A FileSystem connects to one cluster through a RootServer address or discovery URI.
 * The cluster can start with no pools. Each Pool has its own paths, and opening
 * a path returns a FileStream that serves as the RPC channel for FileService.
 *
 * This example creates a stream in the existing "streams" pool and calls Append.
 * To create the pool first, use fs->create_pool("streams", &pool) in place of
 * open_pool. Append currently demonstrates the API without writing chunk data.
 *
 * @code{.cpp}
 * #include <pain/pain.h>
 * #include <iostream>
 * #include <memory>
 *
 * int main(int argc, char* argv[]) {
 *     const char* uri = argc > 1 ? argv[1] : "127.0.0.1:8201";
 *     pain::FileSystem* fs = nullptr;
 *     auto status = pain::FileSystem::create(uri, &fs);
 *     if (!status.ok()) {
 *         std::cerr << "create filesystem failed: " << status.error_str() << std::endl;
 *         return 1;
 *     }
 *     std::unique_ptr<pain::FileSystem> fs_guard(fs);
 *
 *     pain::Pool* pool = nullptr;
 *     status = fs->open_pool("streams", &pool);
 *     if (!status.ok()) {
 *         std::cerr << "open pool failed: " << status.error_str() << std::endl;
 *         return 1;
 *     }
 *     std::unique_ptr<pain::Pool> pool_guard(pool);
 *
 *     pain::FileStream* file = nullptr;
 *     status = pool->open("/tmp/hello.txt", O_CREAT | O_WRONLY, &file);
 *     if (!status.ok()) {
 *         std::cerr << "open file failed: " << status.error_str() << std::endl;
 *         return 1;
 *     }
 *     std::unique_ptr<pain::FileStream> file_guard(file);
 *
 *     pain::proto::FileService::Stub stub(file);
 *     pain::Controller cntl;
 *     pain::proto::AppendRequest request;
 *     pain::proto::AppendResponse response;
 *     cntl.request_attachment().append("hello world");
 *     stub.Append(&cntl, &request, &response, nullptr);
 *     if (cntl.Failed()) {
 *         std::cerr << "append failed: " << cntl.ErrorText() << std::endl;
 *         return 1;
 *     }
 *     std::cout << "append success, offset: " << response.offset() << std::endl;
 *     return 0;
 * }
 * @endcode
 */
class FileSystem {
public:
    FileSystem(const FileSystem&) = delete;
    FileSystem& operator=(const FileSystem&) = delete;
    ~FileSystem();

    static Status create(const char* uri, FileSystem** fs);

    // Create the pool on the RootServer and wait for its partitions to be ready.
    Status create_pool(const char* name, Pool** pool);
    Status create_pool(const char* name, const PoolOptions& options, Pool** pool);
    // Open an existing pool without creating it. The caller owns the returned handle.
    Status open_pool(const char* name, Pool** pool);

private:
    explicit FileSystem(std::unique_ptr<brpc::Channel> asura);
    std::unique_ptr<brpc::Channel> _asura;
};

} // namespace pain
