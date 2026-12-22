#include <pain/base/file_id.h>

#include <butil/big_endian.h>
#include <algorithm>
#include "base/id_codec.h"

namespace pain {
namespace {

constexpr size_t kPoolOffset = 4;
constexpr size_t kSeqOffset = 8;
constexpr unsigned kPartitionShift = 40;

} // namespace

Status FileID::make(uint32_t cluster, uint32_t pool, uint32_t partition, uint64_t local_seq, FileID* result) {
    if (result == nullptr || cluster == 0 || pool == 0 || partition == 0 || partition > kMaxPartition ||
        local_seq == 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid file identity");
    }
    if (local_seq > kMaxLocalSeq) {
        return Status(PAIN_ERR_RESOURCE_EXHAUSTED, "File sequence exhausted");
    }
    auto* data = result->_data.data();
    butil::WriteBigEndian(data, cluster);
    butil::WriteBigEndian(data + kPoolOffset, pool);
    butil::WriteBigEndian(data + kSeqOffset, (uint64_t{partition} << kPartitionShift) | local_seq);
    return Status::OK();
}

Status FileID::parse(std::string_view bytes, FileID* result) {
    if (bytes.size() != kSize || result == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Expected a 16-byte FileID");
    }
    if (bytes[kSeqOffset] != 0) {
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
    return id_codec::read<uint32_t>(as_bytes(), 0);
}
uint32_t FileID::pool_id() const {
    return id_codec::read<uint32_t>(as_bytes(), kPoolOffset);
}
uint32_t FileID::partition_id() const {
    return id_codec::read<uint16_t>(as_bytes(), kSeqOffset + 1);
}
uint64_t FileID::local_seq() const {
    return id_codec::read<uint64_t>(as_bytes(), kSeqOffset) & kMaxLocalSeq;
}
std::string FileID::to_string() const {
    return id_codec::hex_encode(as_bytes());
}
Status FileID::from_str(std::string_view text, FileID* result) {
    return id_codec::hex_decode(text, result);
}

FileID FileID::from_str_or_die(std::string_view text) {
    return id_codec::from_str_or_die<FileID>(text);
}

} // namespace pain
