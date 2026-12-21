#include <pain/base/file_id.h>

#include <butil/big_endian.h>
#include <algorithm>
#include "base/id_codec.h"

namespace pain {
namespace {

constexpr size_t POOL_OFFSET = 4;
constexpr size_t SEQ_OFFSET = 8;
constexpr unsigned PARTITION_SHIFT = 40;

} // namespace

Status FileID::make(uint32_t cluster, uint32_t pool, uint32_t partition, uint64_t local_seq, FileID* result) {
    if (result == nullptr || cluster == 0 || pool == 0 || partition == 0 || partition > MAX_PARTITION ||
        local_seq == 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid file identity");
    }
    if (local_seq > MAX_LOCAL_SEQ) {
        return Status(PAIN_ERR_RESOURCE_EXHAUSTED, "File sequence exhausted");
    }
    auto* data = result->_data.data();
    butil::WriteBigEndian(data, cluster);
    butil::WriteBigEndian(data + POOL_OFFSET, pool);
    butil::WriteBigEndian(data + SEQ_OFFSET, (uint64_t{partition} << PARTITION_SHIFT) | local_seq);
    return Status::OK();
}

Status FileID::parse(std::string_view bytes, FileID* result) {
    if (bytes.size() != SIZE || result == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Expected a 16-byte FileID");
    }
    if (bytes[SEQ_OFFSET] != 0) {
        return Status(PAIN_ERR_UNIMPLEMENTED, "Unsupported FileID extension");
    }
    FileID file;
    std::ranges::copy(bytes, file._data.begin());
    if (file.cluster_id() == 0 || file.pool_id() == 0 || file.partition_id() == 0 || file.local_seq() == 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid FileID");
    }
    *result = file;
    return Status::OK();
}

uint32_t FileID::cluster_id() const {
    return id_codec::read<uint32_t>(bytes(), 0);
}
uint32_t FileID::pool_id() const {
    return id_codec::read<uint32_t>(bytes(), POOL_OFFSET);
}
uint32_t FileID::partition_id() const {
    return id_codec::read<uint16_t>(bytes(), SEQ_OFFSET + 1);
}
uint64_t FileID::local_seq() const {
    return id_codec::read<uint64_t>(bytes(), SEQ_OFFSET) & MAX_LOCAL_SEQ;
}
std::string FileID::str() const {
    return id_codec::hex_encode(bytes());
}
Status FileID::from_str(std::string_view text, FileID* result) {
    return id_codec::hex_decode(text, result);
}

FileID FileID::from_str_or_die(std::string_view text) {
    return id_codec::from_str_or_die<FileID>(text);
}

} // namespace pain
