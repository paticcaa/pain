#pragma once

#include <gtest/gtest.h>
#include <pain/base/chunk_id.h>
#include <pain/base/file_id.h>

namespace pain::oni {

inline ChunkID test_chunk_id(uint32_t index = 0, uint32_t cluster = 1) {
    FileID file;
    EXPECT_TRUE(FileID::make(cluster, 1, 1, 1, &file).ok());
    ChunkID id;
    EXPECT_TRUE(ChunkID::make(file, index, 1, 0, &id).ok());
    return id;
}

} // namespace pain::oni
