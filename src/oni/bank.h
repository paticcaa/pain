#pragma once

#include <pain/base/chunk_id.h>
#include <map>
#include <utility>
#include "oni/chunk.h"
#include "oni/store.h"

namespace pain::oni {

class Bank {
public:
    Bank(StorePtr store, uint32_t cluster_id, uint32_t oni_id) :
        _store(std::move(store)),
        _cluster_id(cluster_id),
        _oni_id(oni_id) {}

    Status load();

    Status create_chunk(ChunkOptions options, const ChunkID& id, ChunkPtr* chunk);

    Status get_chunk(ChunkID chunk_id, ChunkPtr* chunk);

    Status remove_chunk(ChunkID chunk_id);

    bool list_chunk(ChunkID start, uint32_t limit, std::function<void(ChunkID chunk_id)> cb);

private:
    StorePtr _store;
    const uint32_t _cluster_id;
    const uint32_t _oni_id;
    std::map<ChunkID, ChunkPtr> _chunks;
    mutable bthread::Mutex _mutex;
};

} // namespace pain::oni
