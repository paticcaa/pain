#pragma once

#include <pain/status.h>
#include <cstdint>
#include <memory>
#include <optional>
#include <variant>

namespace pain {
namespace proto::yama {
class Pool;
}

class FileStream;

/// Read or append to an existing stream, or create a new stream for appending.
enum class OpenMode {
    kRead,
    kAppend,
    kCreate
};

/// Request adaptive placement, distinct hosts or distinct racks.
enum class FailureDomain {
    kAuto,
    kHost,
    kRack
};

/// Store identical copies of each chunk.
struct Replication {
    /// Number of copies, from 1 through 256.
    uint32_t replicas = 0;
};

/// Split each chunk into data and parity shards. The total cannot exceed 256.
struct ErasureCoding {
    /// Number of data shards, at least one.
    uint32_t k = 0;
    /// Number of parity shards, at least one.
    uint32_t m = 0;
};

/// Choose either replication or erasure coding for stream data.
using Redundancy = std::variant<Replication, ErasureCoding>;

/// Only `kCreate` accepts storage options. Omit both to use the pool defaults.
struct OpenOptions {
    /// How to open the stream. The default is read-only.
    OpenMode mode = OpenMode::kRead;
    /// Override the data redundancy independently of the metadata replica count.
    std::optional<Redundancy> redundancy = std::nullopt;
    /// Omit to inherit the pool policy. Explicit `kAuto` requests adaptive placement.
    std::optional<FailureDomain> failure_domain = std::nullopt;
};

/// A separate namespace for stream paths. Manage the handle with `std::unique_ptr<pain::Pool>`.
/// Paths must start with `/`. Repeated slashes collapse, trailing slashes are removed and `.` and `..` are rejected.
class Pool {
public:
    Pool(const Pool&) = delete;
    Pool& operator=(const Pool&) = delete;
    /// Release the local handle. The pool remains available to other clients.
    ~Pool();

    /// Create or open a stream. Parent directories need no separate creation.
    /// @param path Absolute stream path in this pool.
    /// @param options Use `{}` for read-only access, `kAppend` to append or `kCreate` for exclusive creation.
    /// @param file_stream Output pointer that receives a caller-owned stream handle on success.
    /// @return Invalid options return `PAIN_ERR_INVALID_ARGUMENT`. Until placement is available, explicit storage
    /// options return `PAIN_ERR_UNIMPLEMENTED` without creating a stream.
    Status open(const char* path, const OpenOptions& options, FileStream** file_stream);

    /// @internal
    Status remove(const char* path);

    /// Create a directory entry in the pool.
    /// @param path Absolute directory path.
    /// @return The directory creation status.
    Status mkdir(const char* path);

private:
    friend class FileSystem;
    explicit Pool(proto::yama::Pool&& routes);
    static Status from_routes(proto::yama::Pool&& routes, Pool** pool);

    std::unique_ptr<const proto::yama::Pool> _routes;
};

} // namespace pain
