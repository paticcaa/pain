#include <pain/base/chunk_id.h>

#include <butil/big_endian.h>
#include <algorithm>
#include "base/id_codec.h"

namespace pain {
namespace {

constexpr size_t INDEX_OFFSET = FileID::SIZE;
constexpr size_t PG_OFFSET = INDEX_OFFSET + sizeof(uint32_t);
constexpr unsigned PG_SHIFT = 8;

} // namespace

Status ChunkID::make(const FileID& file, uint64_t index, uint32_t pg, uint32_t replica, ChunkID* result) {
    if (result == nullptr || file.cluster_id() == 0 || pg == 0 || pg > MAX_PG || replica >= MAX_REPLICAS) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid chunk identity");
    }
    if (index > UINT32_MAX) {
        return Status(PAIN_ERR_RESOURCE_EXHAUSTED, "Chunk index exhausted");
    }
    auto* data = result->_data.data();
    std::ranges::copy(file.bytes(), data);
    butil::WriteBigEndian(data + INDEX_OFFSET, static_cast<uint32_t>(index));
    butil::WriteBigEndian(data + PG_OFFSET, (pg << PG_SHIFT) | replica);
    return Status::OK();
}

Status ChunkID::parse(std::string_view bytes, ChunkID* result) {
    if (bytes.size() != SIZE || result == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Expected a 24-byte ChunkID");
    }
    FileID file;
    auto status = FileID::parse(bytes.substr(0, FileID::SIZE), &file);
    if (!status.ok()) {
        return status;
    }
    if ((id_codec::read<uint32_t>(bytes, PG_OFFSET) >> PG_SHIFT) == 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid PG in ChunkID");
    }
    std::ranges::copy(bytes, result->_data.begin());
    return Status::OK();
}

FileID ChunkID::file_id() const {
    FileID file;
    std::copy_n(_data.begin(), FileID::SIZE, file._data.begin());
    return file;
}
uint32_t ChunkID::chunk_index() const {
    return id_codec::read<uint32_t>(bytes(), INDEX_OFFSET);
}
uint32_t ChunkID::pg_id() const {
    return id_codec::read<uint32_t>(bytes(), PG_OFFSET) >> PG_SHIFT;
}
uint8_t ChunkID::replica_index() const {
    return static_cast<uint8_t>(_data.back());
}
std::string ChunkID::str() const {
    return id_codec::hex_encode(bytes());
}
Status ChunkID::from_str(std::string_view text, ChunkID* result) {
    return id_codec::hex_decode(text, result);
}

ChunkID ChunkID::from_str_or_die(std::string_view text) {
    return id_codec::from_str_or_die<ChunkID>(text);
}

} // namespace pain
