#pragma once

#include <pain/status.h>
#include <memory>

namespace pain {

class FileStream;
class FileSystemImpl;
class FileSystem {
public:
    FileSystem(const FileSystem&) = delete;
    FileSystem(FileSystem&&) = delete;
    FileSystem& operator=(const FileSystem&) = delete;
    FileSystem& operator=(FileSystem&&) = delete;
    ~FileSystem();

    // Connect to an existing pool through the RootServer endpoint or discovery URI.
    static Status create(const char* uri, const char* pool, FileSystem** fs);
    // The short form selects the explicitly provisioned pool named "default".
    static Status create(const char* uri, FileSystem** fs);
    Status open(const char* path, int flags, FileStream** file_stream);
    Status remove(const char* path);
    Status mkdir(const char* path);

private:
    explicit FileSystem(std::unique_ptr<FileSystemImpl> impl);
    std::unique_ptr<FileSystemImpl> _impl;
};

} // namespace pain
