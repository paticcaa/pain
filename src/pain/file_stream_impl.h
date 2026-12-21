#pragma once

#include "pain/proto/common.pb.h"
#include "pain/proto/pain.pb.h"

#define FILE_STREAM_METHOD(name)                                                                                       \
    void name(::google::protobuf::RpcController* controller,                                                           \
              const ::pain::proto::name##Request* request,                                                             \
              ::pain::proto::name##Response* response,                                                                 \
              ::google::protobuf::Closure* done) override

namespace pain {

class Controller;

class FileStreamImpl final : public pain::proto::FileService {
public:
    ~FileStreamImpl() override = default;
    FILE_STREAM_METHOD(Append);
    FILE_STREAM_METHOD(Read);

private:
    friend class Pool;
    FileStreamImpl() = default;
    proto::FileInfo _file_info;
};

} // namespace pain

#undef FILE_STREAM_METHOD
