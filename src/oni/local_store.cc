#include "oni/local_store.h"

#include <fcntl.h>
#include <pain/base/future.h>
#include <pain/base/plog.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/xattr.h>
#include <unistd.h>
#include <filesystem>
#include <format>
#include <utility>
#include <boost/assert.hpp>
#include "butil/iobuf.h"
#include "oni/file_handle.h"
#include "oni/store.h"

namespace pain::oni {

class LocalFileHandle : public FileHandle {
public:
    LocalFileHandle(int fd, StorePtr store) : FileHandle(store), _fd(fd) {}

    ~LocalFileHandle() override {
        BOOST_ASSERT(_fd > 0);
        close(_fd);
    };

    int64_t handle() const {
        return _fd;
    }

private:
    int64_t _fd = 0;
};

LocalStore::LocalStore(const char* data_path) : _data_path(data_path) {
    BOOST_ASSERT(data_path != nullptr);
    constexpr mode_t kDirectoryMode = 0774;
    int r = ::mkdir(data_path, kDirectoryMode);
    if (r < 0 && errno != EEXIST) {
        PLOG_ERROR(("desc", "failed to create data path")("path", data_path));
    }
}

Future<Status> LocalStore::open(const char* path, int flags, FileHandlePtr* fh) {
    if (path == nullptr) {
        return make_ready_future(Status(EINVAL, "path is nullptr"));
    }
    if (fh == nullptr) {
        return make_ready_future(Status(EINVAL, "fh is nullptr"));
    }
    auto data_path = std::format("{}/{}", _data_path, path);
    constexpr mode_t kFileMode = 0666;
    int fd = ::open(data_path.c_str(), flags, kFileMode);
    if (fd < 0) {
        return make_ready_future(Status(errno, "failed to open file"));
    }
    PLOG_DEBUG(("desc", "open file")("path", data_path)("fd", fd));
    *fh = FileHandlePtr(new LocalFileHandle(fd, this));
    return make_ready_future(Status::OK());
}

Future<Status> LocalStore::append(FileHandlePtr fh, uint64_t offset, IOBuf buf) {
    std::ignore = offset;
    if (fh == nullptr) {
        return make_ready_future(Status(EINVAL, "fh is nullptr"));
    }

    int fd = fh->as<LocalFileHandle>()->handle();

    auto buf_size = buf.size();
    auto nw = buf.cut_into_file_descriptor(fd, buf_size);
    if (nw < 0) {
        return make_ready_future(Status(errno, "failed to write to file"));
    }
    if (!std::cmp_equal(nw, buf_size)) {
        return make_ready_future(Status(EIO, "short write to file"));
    }
    PLOG_DEBUG(("desc", "append to file")("fd", fd)("nw", nw)("buf_size", buf_size));

    return make_ready_future(Status::OK());
}

Future<Status> LocalStore::read(FileHandlePtr fh, uint64_t offset, uint64_t size, IOBuf* buf) {
    if (fh == nullptr) {
        return make_ready_future(Status(EINVAL, "fh is nullptr"));
    }
    if (buf == nullptr) {
        return make_ready_future(Status(EINVAL, "buf is nullptr"));
    }

    int fd = fh->as<LocalFileHandle>()->handle();

    butil::IOPortal iop;

    auto r = lseek(fd, offset, SEEK_SET);
    if (r < 0) {
        return make_ready_future(Status(errno, "failed to lseek"));
    }

    auto nr = iop.append_from_file_descriptor(fd, size);
    if (nr < 0) {
        return make_ready_future(Status(errno, "failed to read from file"));
    }

    if (std::cmp_not_equal(nr, size)) {
        return make_ready_future(Status(EINVAL, "invalid size"));
    }

    iop.swap(*buf);

    return make_ready_future(Status::OK());
}

Future<Status> LocalStore::seal(FileHandlePtr fh) {
    if (fh == nullptr) {
        return make_ready_future(Status(EINVAL, "fh is nullptr"));
    }

    int fd = fh->as<LocalFileHandle>()->handle();
    constexpr mode_t kSealedMode = 0444;
    int r = ::fchmod(fd, kSealedMode);
    if (r < 0) {
        return make_ready_future(Status(errno, "failed to fchmod"));
    }
    return make_ready_future(Status::OK());
}

Future<Status> LocalStore::size(FileHandlePtr fh, uint64_t* size) {
    if (fh == nullptr) {
        return make_ready_future(Status(EINVAL, "fh is nullptr"));
    }
    if (size == nullptr) {
        return make_ready_future(Status(EINVAL, "size is nullptr"));
    }

    int fd = fh->as<LocalFileHandle>()->handle();
    struct stat st;
    if (fstat(fd, &st) < 0) {
        return make_ready_future(Status(errno, "failed to fstat"));
    }

    *size = st.st_size;
    return make_ready_future(Status::OK());
}

Future<Status> LocalStore::remove(const char* path) {
    if (path == nullptr) {
        return make_ready_future(Status(EINVAL, "path is nullptr"));
    }

    auto data_path = std::format("{}/{}", _data_path, path);
    int r = ::unlink(data_path.c_str());
    if (r < 0) {
        return make_ready_future(Status(errno, "failed to unlink"));
    }
    return make_ready_future(Status::OK());
}

Future<Status> LocalStore::set_attr(FileHandlePtr fh, const char* key, const char* value) {
    if (fh == nullptr) {
        return make_ready_future(Status(EINVAL, "fh is nullptr"));
    }
    if (key == nullptr) {
        return make_ready_future(Status(EINVAL, "key is nullptr"));
    }
    if (value == nullptr) {
        return make_ready_future(Status(EINVAL, "value is nullptr"));
    }

    int fd = fh->as<LocalFileHandle>()->handle();
    int r = fsetxattr(fd, key, value, strlen(value), 0);
    if (r < 0) {
        return make_ready_future(Status(errno, "failed to fsetxattr"));
    }
    return make_ready_future(Status::OK());
}

Future<Status> LocalStore::get_attr(FileHandlePtr fh, const char* key, std::string* value) {
    if (fh == nullptr) {
        return make_ready_future(Status(EINVAL, "fh is nullptr"));
    }
    if (key == nullptr) {
        return make_ready_future(Status(EINVAL, "key is nullptr"));
    }
    if (value == nullptr) {
        return make_ready_future(Status(EINVAL, "value is nullptr"));
    }

    int fd = fh->as<LocalFileHandle>()->handle();
    constexpr size_t kBufferSize = 1024;
    char buf[kBufferSize];
    int r = fgetxattr(fd, key, buf, sizeof(buf));
    if (r < 0) {
        return make_ready_future(Status(errno, "failed to fgetxattr"));
    }
    *value = std::string(buf, r);
    return make_ready_future(Status::OK());
}

Future<Status> LocalStore::list_attrs(FileHandlePtr fh, std::map<std::string, std::string>* attrs) {
    if (fh == nullptr) {
        return make_ready_future(Status(EINVAL, "fh is nullptr"));
    }
    if (attrs == nullptr) {
        return make_ready_future(Status(EINVAL, "attrs is nullptr"));
    }

    int fd = fh->as<LocalFileHandle>()->handle();
    constexpr size_t kBufferSize = 1024;
    char buf[kBufferSize];
    int r = flistxattr(fd, buf, sizeof(buf));
    if (r < 0) {
        return make_ready_future(Status(errno, "failed to flistxattr"));
    }

    for (int i = 0; i < r; i++) {
        constexpr size_t kKeySize = 1024;
        char key[kKeySize];
        int n = fgetxattr(fd, buf + i, key, sizeof(key));
        if (n < 0) {
            return make_ready_future(Status(errno, "failed to fgetxattr"));
        }
        std::string value;
        auto status = get_attr(fh, key, &value).get();
        if (!status.ok()) {
            return make_ready_future(std::move(status));
        }
        (*attrs)[key] = value;
        i += strlen(buf + i);
    }

    return make_ready_future(Status::OK());
}

Status LocalStore::for_each(std::function<void(const char* path)> cb) {
    std::error_code error;
    std::filesystem::directory_iterator it(_data_path, error);
    while (!error && it != std::filesystem::directory_iterator{}) {
        if (std::filesystem::is_regular_file(it->symlink_status(error))) {
            cb(it->path().filename().c_str());
        }
        if (!error) {
            it.increment(error);
        }
    }
    return error ? Status(error.value(), error.message()) : Status::OK();
}

} // namespace pain::oni
