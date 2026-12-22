#include <gtest/gtest.h>
#include <pain/base/file_id.h>

namespace pain {
namespace {
// NOLINTBEGIN(readability-magic-numbers)

TEST(FileID, ProposalEncoding) {
    FileID file;
    ASSERT_TRUE(FileID::make(1, 2, 3, 42, &file).ok());
    EXPECT_EQ(file.to_string(), "0000000100000002000003000000002a");
    EXPECT_EQ(file.cluster_id(), 1);
    EXPECT_EQ(file.pool_id(), 2);
    EXPECT_EQ(file.partition_id(), 3);
    EXPECT_EQ(file.local_seq(), 42);
    FileID decoded;
    ASSERT_TRUE(FileID::from_str(file.to_string(), &decoded).ok());
    EXPECT_EQ(decoded, file);
}

TEST(FileID, LimitsDoNotTruncateOrCarry) {
    FileID last;
    ASSERT_TRUE(FileID::make(UINT32_MAX, UINT32_MAX, UINT16_MAX, FileID::kMaxLocalSeq, &last).ok());
    EXPECT_EQ(last.to_string(), "ffffffffffffffff00ffffffffffffff");
    EXPECT_EQ(last.local_seq(), FileID::kMaxLocalSeq);
    FileID file;
    EXPECT_EQ(FileID::make(1, 2, 3, FileID::kMaxLocalSeq + 1, &file).error_code(), PAIN_ERR_RESOURCE_EXHAUSTED);
    EXPECT_EQ(FileID::make(1, 2, 65536, 1, &file).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_EQ(FileID::make(0, 1, 1, 1, &file).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_EQ(FileID::make(1, 0, 1, 1, &file).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_EQ(FileID::make(1, 1, 0, 1, &file).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_EQ(FileID::make(1, 1, 1, 0, &file).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    ASSERT_TRUE(FileID::make(1, 1, 1, 1, &file).ok());
    EXPECT_LT(file, last);
}

TEST(FileID, FromStrOrDieUsesTheSameValidation) {
    constexpr std::string_view kText = "0000000100000002000003000000002a";
    EXPECT_EQ(FileID::from_str_or_die(kText).to_string(), kText);
    EXPECT_DEATH(FileID::from_str_or_die("0000000100000002010003000000002a"), "Unsupported FileID extension");
}

TEST(FileID, RejectsMalformedOrUnsupportedInput) {
    FileID file;
    ASSERT_TRUE(FileID::make(1, 2, 3, 4, &file).ok());
    auto hex = file.to_string();
    hex.back() = 'g';
    EXPECT_EQ(FileID::from_str(hex, &file).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_EQ(FileID::from_str("ff", &file).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_EQ(FileID::parse("", &file).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    EXPECT_EQ(FileID::parse(std::string(16, 0), &file).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    std::string bytes(file.as_bytes());
    bytes[8] = 1;
    EXPECT_EQ(FileID::parse(bytes, &file).error_code(), PAIN_ERR_UNIMPLEMENTED);
}

// NOLINTEND(readability-magic-numbers)
} // namespace
} // namespace pain
