#pragma once

#include <pain/base/file_id.h>

namespace pain {

/// A 24-byte identity for one replica or erasure-coded shard. Its 16-byte `FileID` prefix is followed by the
/// chunk index, placement group and replica index in big-endian order. A default-constructed ID is invalid.
class ChunkID {
public:
    /// Largest nonzero placement group number.
    static constexpr uint32_t MAX_PG = (1U << 24) - 1;
    /// Maximum number of replica or shard positions in a placement group.
    static constexpr uint32_t MAX_REPLICAS = 256;
    /// Encoded length in bytes, excluding the format version.
    static constexpr size_t SIZE = 24;

    /// Encode the identity of one replica using a placement chosen by the metadata server.
    /// @param file Valid identity of the owning file.
    /// @param index Zero-based logical chunk index within the file, up to `UINT32_MAX`.
    /// @param pg Placement group number from 1 through `MAX_PG`.
    /// @param replica Zero-based position in the group, strictly below `MAX_REPLICAS`.
    /// @param result Non-null output pointer. The value changes only on success.
    /// @return OK on success, `PAIN_ERR_RESOURCE_EXHAUSTED` on index overflow or `PAIN_ERR_INVALID_ARGUMENT` for
    /// invalid arguments.
    static Status make(const FileID& file, uint64_t index, uint32_t pg, uint32_t replica, ChunkID* result);

    /// Decode the binary representation after checking the enclosing record's format version.
    /// @param bytes Exactly 24 bytes, without a version prefix.
    /// @param result Non-null output pointer. The value changes only on success.
    /// @return OK on success, `PAIN_ERR_UNIMPLEMENTED` for an unsupported file ID extension or
    /// `PAIN_ERR_INVALID_ARGUMENT` for invalid arguments.
    static Status parse(std::string_view bytes, ChunkID* result);

    /// Parse the hexadecimal representation of an ID from external input.
    /// @param text Exactly 48 hexadecimal digits, without a prefix or separators.
    /// @param result Non-null output pointer. The value changes only on success.
    /// @return The binary parser's status, or `PAIN_ERR_INVALID_ARGUMENT` for malformed text.
    static Status from_str(std::string_view text, ChunkID* result);

    /// Parse a trusted constant. Invalid input terminates the process. Use `from_str` for external input.
    /// @param text Exactly 48 hexadecimal digits, without a prefix or separators.
    /// @return The decoded ID.
    static ChunkID from_str_or_die(std::string_view text);

    /// @return A copy of the owning file's identity.
    FileID file_id() const;

    /// @return The zero-based logical chunk index within the file.
    uint32_t chunk_index() const;

    /// @return The 24-bit placement group number.
    uint32_t pg_id() const;

    /// @return The replica or shard position in the group. A disk number is assigned separately.
    uint8_t replica_index() const;

    /// @return A non-owning view of the 24 encoded bytes. Keep the ID alive and unchanged while using the view.
    std::string_view bytes() const {
        return {_data.data(), _data.size()};
    }

    /// @return The ID as 48 lowercase hexadecimal digits.
    std::string str() const;

    /// @param other ID to compare with this one.
    /// @return True if all encoded bytes match.
    bool operator==(const ChunkID& other) const = default;

    /// @param other ID to compare with this one.
    /// @return The lexicographic ordering of the encoded bytes.
    auto operator<=>(const ChunkID& other) const {
        return bytes() <=> other.bytes();
    }

private:
    std::array<char, SIZE> _data{};
};

static_assert(sizeof(ChunkID) == ChunkID::SIZE);

} // namespace pain
