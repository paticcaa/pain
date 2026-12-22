#pragma once

#include <pain/status.h>
#include <array>
#include <cstdint>
#include <string>
#include <string_view>

namespace pain {

/// Format version carried alongside binary file and chunk IDs in RPC and storage records.
inline constexpr uint32_t kObjectIdVersion = 1;

/// A 16-byte file identity in big-endian order. It records the cluster, pool, creation partition and local sequence.
/// The ID stays with the file when its serving partition changes. A default-constructed ID is invalid.
class FileID {
public:
    /// Largest nonzero creation partition number.
    static constexpr uint32_t kMaxPartition = UINT16_MAX;
    /// Last sequence number a partition can allocate without carrying into the partition number.
    static constexpr uint64_t kMaxLocalSeq = (uint64_t{1} << 40) - 1;
    /// Encoded length in bytes, excluding the format version.
    static constexpr size_t kSize = 16;

    /// Encode an allocated file identity with the reserved byte set to zero.
    /// @param cluster Nonzero cluster number.
    /// @param pool Nonzero pool number within the cluster.
    /// @param partition Creation partition number from 1 through `kMaxPartition`.
    /// @param local_seq Sequence allocated by that partition from 1 through `kMaxLocalSeq`.
    /// @param result Non-null output pointer. The value changes only on success.
    /// @return OK on success, `PAIN_ERR_RESOURCE_EXHAUSTED` on sequence overflow or `PAIN_ERR_INVALID_ARGUMENT` for
    /// invalid arguments.
    static Status make(uint32_t cluster, uint32_t pool, uint32_t partition, uint64_t local_seq, FileID* result);

    /// Decode the binary representation after checking the enclosing record's format version.
    /// @param bytes Exactly 16 bytes, without a version prefix.
    /// @param result Non-null output pointer. The value changes only on success.
    /// @return OK on success, `PAIN_ERR_UNIMPLEMENTED` for an unsupported file ID extension or
    /// `PAIN_ERR_INVALID_ARGUMENT` for invalid arguments.
    static Status parse(std::string_view bytes, FileID* result);

    /// Parse the hexadecimal representation of an ID from external input.
    /// @param text Exactly 32 hexadecimal digits, without a prefix or separators.
    /// @param result Non-null output pointer. The value changes only on success.
    /// @return The binary parser's status, or `PAIN_ERR_INVALID_ARGUMENT` for malformed text.
    static Status from_str(std::string_view text, FileID* result);

    /// Parse a trusted constant. Invalid input terminates the process. Use `from_str` for external input.
    /// @param text Exactly 32 hexadecimal digits, without a prefix or separators.
    /// @return The decoded ID.
    static FileID from_str_or_die(std::string_view text);

    /// @return The cluster number.
    uint32_t cluster_id() const;

    /// @return The pool number within the cluster.
    uint32_t pool_id() const;

    /// @return The creation partition number. Use the current partition table for routing.
    uint32_t partition_id() const;

    /// @return The 40-bit sequence assigned by the creation partition.
    uint64_t local_seq() const;

    /// @return A non-owning view of the 16 encoded bytes. Keep the ID alive and unchanged while using the view.
    std::string_view as_bytes() const {
        return {_data.data(), _data.size()};
    }

    /// @return The ID as 32 lowercase hexadecimal digits.
    std::string to_string() const;

    /// @param other ID to compare with this one.
    /// @return True if all encoded bytes match.
    bool operator==(const FileID& other) const = default;

    /// @param other ID to compare with this one.
    /// @return The lexicographic ordering of the encoded bytes.
    auto operator<=>(const FileID& other) const {
        return as_bytes() <=> other.as_bytes();
    }

private:
    friend class ChunkID;
    std::array<char, kSize> _data{};
};

static_assert(sizeof(FileID) == FileID::kSize);

} // namespace pain
