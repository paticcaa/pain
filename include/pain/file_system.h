#pragma once

#include <pain/pool.h>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace brpc {
class Channel;
}

namespace pain {

/// Options for creating a pool. Yama supplies defaults for omitted settings.
struct PoolOptions {
    /// Replicas per partition. The default is three. Choose a positive count up to the number of online Asura
    /// instances.
    std::optional<uint32_t> replica_count;
    /// Absolute path prefixes in strictly increasing byte order. An empty list uses the default 12 partitions.
    std::vector<std::string> split_keys;
};

/// A connection to one cluster. Use the same handle for multiple pools.
/// Keep the returned handle in a `std::unique_ptr<pain::FileSystem>` to release it on every exit path.
class FileSystem {
public:
    FileSystem(const FileSystem&) = delete;
    FileSystem& operator=(const FileSystem&) = delete;
    /// Release the connection to Yama.
    ~FileSystem();

    /// Configure the connection to Yama. A cluster can have no pools when the connection is created.
    /// @param uri A Yama address such as `127.0.0.1:8201`, `file:///absolute/path/yama.servers` or
    /// `consul://pain-dev-yama`.
    /// @param fs Output pointer that receives a caller-owned handle on success.
    /// @return The channel configuration status. Pool lookup occurs when opening or creating a pool.
    static Status create(const char* uri, FileSystem** fs);

    /// Create a pool with the default settings and wait for it to become ready.
    /// @param name Pool name within this cluster.
    /// @param pool Output pointer that receives a caller-owned pool handle on success.
    /// @return The creation status. After a timeout, check the pool with `open_pool`.
    Status create_pool(const char* name, Pool** pool);

    /// Create a pool with custom settings. Retrying with the same name and settings reuses the existing pool.
    /// @param name Pool name within this cluster.
    /// @param options Replica count and split keys. A different configuration for an existing name causes a conflict.
    /// @param pool Output pointer that receives a caller-owned pool handle on success.
    /// @return The creation status. The SDK waits up to 60 seconds after placement. A timeout preserves the placement.
    Status create_pool(const char* name, const PoolOptions& options, Pool** pool);

    /// Open an existing pool without creating it.
    /// @param name Pool name within this cluster.
    /// @param pool Output pointer that receives a caller-owned pool handle on success.
    /// @return A failure status if the pool does not exist or is not ready.
    Status open_pool(const char* name, Pool** pool);

private:
    explicit FileSystem(std::unique_ptr<brpc::Channel> yama);
    Status wait_for_pool(const char* name, proto::yama::Pool& routes, std::chrono::steady_clock::time_point deadline);

    std::unique_ptr<brpc::Channel> _yama;
};

} // namespace pain
