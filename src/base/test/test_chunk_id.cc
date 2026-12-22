#include <gtest/gtest.h>
#include <pain/base/chunk_id.h>
#include <pain/base/file_id.h>
#include <set>

namespace pain {
namespace {
// NOLINTBEGIN(readability-magic-numbers)

TEST(ChunkID, ProposalEncodingAndRepeatedPlacementGroup) {
    const auto file = FileID::from_str_or_die("0000000100000002000003000000002a");
    std::set<ChunkID> ids;
    constexpr uint32_t kPgIds[] = {7, 12, 7};
    for (uint32_t i = 0; i < std::size(kPgIds); ++i) {
        for (uint32_t replica = 0; replica < 3; ++replica) {
            ChunkID id;
            ASSERT_TRUE(ChunkID::make(file, i, kPgIds[i], replica, &id).ok());
            EXPECT_EQ(id.file_id(), file);
            EXPECT_EQ(id.chunk_index(), i);
            EXPECT_EQ(id.pg_id(), kPgIds[i]);
            EXPECT_EQ(id.replica_index(), replica);
            EXPECT_TRUE(ids.insert(id).second);
            ChunkID copy;
            ASSERT_TRUE(ChunkID::from_str(id.to_string(), &copy).ok());
            EXPECT_EQ(copy, id);
        }
    }
    ChunkID example;
    ASSERT_TRUE(ChunkID::make(file, 2, 7, 1, &example).ok());
    EXPECT_EQ(example.to_string(), "0000000100000002000003000000002a0000000200000701");
}

TEST(ChunkID, LimitsDoNotTruncateOrCarry) {
    FileID file;
    ASSERT_TRUE(FileID::make(UINT32_MAX, UINT32_MAX, UINT16_MAX, FileID::kMaxLocalSeq, &file).ok());
    ChunkID id;
    ASSERT_TRUE(ChunkID::make(file, UINT32_MAX, ChunkID::kMaxPg, 255, &id).ok());
    EXPECT_EQ(id.to_string(), file.to_string() + "ffffffffffffffff");
    EXPECT_EQ(id.pg_id(), ChunkID::kMaxPg);
    EXPECT_EQ(id.replica_index(), 255);
    EXPECT_EQ(id.chunk_index(), UINT32_MAX);
    EXPECT_EQ(ChunkID::make(file, 1ULL << 32, 7, 0, &id).error_code(), PAIN_ERR_RESOURCE_EXHAUSTED);
    EXPECT_EQ(ChunkID::make(file, 1, 0, 0, &id).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_EQ(ChunkID::make(file, 1, 1U << 24, 0, &id).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_EQ(ChunkID::make(file, 1, 7, 256, &id).error_code(), PAIN_ERR_INVALID_ARGUMENT);
}

TEST(ChunkID, FromStrOrDieUsesTheSameValidation) {
    constexpr std::string_view kText = "0000000100000002000003000000002a0000000200000701";
    EXPECT_EQ(ChunkID::from_str_or_die(kText).to_string(), kText);
    EXPECT_DEATH(ChunkID::from_str_or_die("0000000100000002000003000000002a0000000200000001"), "Invalid PG in ChunkID");
}

TEST(ChunkID, RejectsMalformedOrUnsupportedInput) {
    FileID file;
    ASSERT_TRUE(FileID::make(1, 2, 3, 4, &file).ok());
    ChunkID id;
    std::string bytes(file.as_bytes());
    bytes[8] = 1;
    EXPECT_EQ(ChunkID::parse(bytes, &id).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    bytes.append(8, 0);
    EXPECT_EQ(ChunkID::parse(bytes, &id).error_code(), PAIN_ERR_UNIMPLEMENTED);
    bytes[8] = 0;
    EXPECT_EQ(ChunkID::parse(bytes, &id).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_EQ(ChunkID::from_str(std::string(48, '-'), &id).error_code(), PAIN_ERR_INVALID_ARGUMENT);
}

// NOLINTEND(readability-magic-numbers)
} // namespace
} // namespace pain
