#include <gtest/gtest.h>
#include "common/object_id_util.h"

namespace pain::common {

TEST(ObjectID, VersionedWireFormatPreservesEveryByte) {
    FileID file;
    ASSERT_TRUE(FileID::make(1, 2, 3, 4, &file).ok());
    proto::FileID record;
    FileID decoded;
    EXPECT_EQ(from_proto(record, &decoded).error_code(), PAIN_ERR_INVALID_ARGUMENT);
    to_proto(file, &record);
    EXPECT_EQ(record.value(), file.as_bytes());
    ASSERT_TRUE(from_proto(record, &decoded).ok());
    EXPECT_EQ(decoded, file);
    record.set_version(kObjectIdVersion + 1);
    EXPECT_EQ(from_proto(record, &decoded).error_code(), PAIN_ERR_UNIMPLEMENTED);

    ChunkID chunk;
    ASSERT_TRUE(ChunkID::make(file, 0, 1, 0, &chunk).ok());
    proto::ChunkID replica;
    to_proto(chunk, &replica);
    EXPECT_EQ(replica.value(), chunk.as_bytes());
    ChunkID copy;
    ASSERT_TRUE(from_proto(replica, &copy).ok());
    EXPECT_EQ(chunk, copy);
    replica.mutable_value()->at(sizeof(uint64_t)) = 1;
    proto::ChunkID forwarded;
    ASSERT_TRUE(forwarded.ParseFromString(replica.SerializeAsString()));
    EXPECT_EQ(forwarded.value(), replica.value());
    EXPECT_EQ(from_proto(forwarded, &copy).error_code(), PAIN_ERR_UNIMPLEMENTED);
    replica.set_version(kObjectIdVersion + 1);
    EXPECT_EQ(from_proto(replica, &copy).error_code(), PAIN_ERR_UNIMPLEMENTED);
}

} // namespace pain::common
