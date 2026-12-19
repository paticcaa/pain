#pragma once

#include <pain/status.h>
#include <memory>

namespace pain {
namespace proto::asura {
class Pool;
}

class FileStream;

// Each pool has its own path namespace and partition routes.
class Pool {
public:
    Pool(const Pool&) = delete;
    Pool& operator=(const Pool&) = delete;
    ~Pool();

    Status open(const char* path, int flags, FileStream** file_stream);
    Status remove(const char* path);
    Status mkdir(const char* path);

private:
    friend class FileSystem;
    explicit Pool(proto::asura::Pool&& routes);
    static Status from_routes(proto::asura::Pool&& routes, Pool** pool);

    std::unique_ptr<const proto::asura::Pool> _routes;
};

} // namespace pain
