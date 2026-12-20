#pragma once

#include <pain/status.h>
#include <memory>

namespace pain {
namespace proto::yama {
class Pool;
}

class FileStream;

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
    /// @param flags Use `O_CREAT | O_WRONLY` for a new path, or `O_RDONLY` or `O_WRONLY` for an existing path.
    /// @param file_stream Output pointer that receives a caller-owned stream handle on success.
    /// @return The open status. Creation fails if the path already exists.
    Status open(const char* path, int flags, FileStream** file_stream);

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
