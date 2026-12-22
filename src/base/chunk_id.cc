#include <pain/base/chunk_id.h>

#include <butil/big_endian.h>
#include <algorithm>
#include "base/id_codec.h"

namespace pain {
namespace {

constexpr size_t kIndexOffset = FileID::kSize;
constexpr size_t kPgOffset = kIndexOffset + sizeof(uint32_t);
constexpr unsigned kPgShift = 8;

} // namespace

Status ChunkID::make(const FileID& file, uint64_t index, uint32_t pg, uint32_t replica, ChunkID* result) {
    if (result == nullptr || file.cluster_id() == 0 || pg == 0 || pg > kMaxPg || replica >= kMaxReplicas) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid chunk identity");
    }
    if (index > UINT32_MAX) {
        return Status(PAIN_ERR_RESOURCE_EXHAUSTED, "Chunk index exhausted");
    }
    auto* data = result->_data.data();
    std::ranges::copy(file.as_bytes(), data);
    butil::WriteBigEndian(data + kIndexOffset, static_cast<uint32_t>(index));
    butil::WriteBigEndian(data + kPgOffset, (pg << kPgShift) | replica);
    return Status::OK();
}

Status ChunkID::parse(std::string_view bytes, ChunkID* result) {
    if (bytes.size() != kSize || result == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Expected a 24-byte ChunkID");
    }
    FileID file;
    auto status = FileID::parse(bytes.substr(0, FileID::kSize), &file);
    if (!status.ok()) {
        return status;
    }
    if ((id_codec::read<uint32_t>(bytes, kPgOffset) >> kPgShift) == 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid PG in ChunkID");
    }
    std::ranges::copy(bytes, result->_data.begin());
    return Status::OK();
}

FileID ChunkID::file_id() const {
    FileID file;
    std::copy_n(_data.begin(), FileID::kSize, file._data.begin());
    return file;
}
uint32_t ChunkID::chunk_index() const {
    return id_codec::read<uint32_t>(as_bytes(), kIndexOffset);
}
uint32_t ChunkID::pg_id() const {
    return id_codec::read<uint32_t>(as_bytes(), kPgOffset) >> kPgShift;
}
uint8_t ChunkID::replica_index() const {
    return static_cast<uint8_t>(_data.back());
}
std::string ChunkID::to_string() const {
    return id_codec::hex_encode(as_bytes());
}
Status ChunkID::from_str(std::string_view text, ChunkID* result) {
    return id_codec::hex_decode(text, result);
}

ChunkID ChunkID::from_str_or_die(std::string_view text) {
    return id_codec::from_str_or_die<ChunkID>(text);
}

} // namespace pain
