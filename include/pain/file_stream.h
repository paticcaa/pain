#pragma once

#include <google/protobuf/service.h>
#include <pain/base/file_id.h>

namespace pain {

class FileStreamImpl;

/// A stream opened by `Pool::open`. Manage the handle with `std::unique_ptr<pain::FileStream>`.
class FileStream : public google::protobuf::RpcChannel {
public:
    /// Close the stream and destroy its handle.
    ~FileStream() override;

    /// @internal
    void CallMethod(const google::protobuf::MethodDescriptor* method,
                    google::protobuf::RpcController* controller,
                    const google::protobuf::Message* request,
                    google::protobuf::Message* response,
                    google::protobuf::Closure* done) override;

    /// Get the file identity captured when this stream was opened.
    /// @return The 16-byte `FileID`, still available after `close()`.
    FileID file_id() const;

    /// Release the stream state and preserve the path. After closing, the caller still owns the handle and must destroy
    /// it.
    void close();

private:
    FileID _file_id;
    FileStreamImpl* _impl = nullptr;
    friend class Pool;
};

} // namespace pain
