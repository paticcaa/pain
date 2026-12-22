#pragma once

#include <pain/base/chunk_id.h>
#include <pain/base/file_id.h>
#include "pain/proto/common.pb.h"

namespace pain::common {

inline void to_proto(const FileID& id, proto::FileID* out) {
    out->set_version(kObjectIdVersion);
    out->set_value(id.as_bytes().data(), id.as_bytes().size());
}

inline void to_proto(const ChunkID& id, proto::ChunkID* out) {
    out->set_version(kObjectIdVersion);
    out->set_value(id.as_bytes().data(), id.as_bytes().size());
}

inline Status from_proto(const proto::FileID& in, FileID* out) {
    if (in.version() != kObjectIdVersion) {
        return Status(in.version() != 0 ? PAIN_ERR_UNIMPLEMENTED : PAIN_ERR_INVALID_ARGUMENT, "Invalid FileID version");
    }
    return FileID::parse(in.value(), out);
}

inline Status from_proto(const proto::ChunkID& in, ChunkID* out) {
    if (in.version() != kObjectIdVersion) {
        return Status(in.version() != 0 ? PAIN_ERR_UNIMPLEMENTED : PAIN_ERR_INVALID_ARGUMENT,
                      "Invalid ChunkID version");
    }
    return ChunkID::parse(in.value(), out);
}

} // namespace pain::common
