#include "oni/bank.h"

namespace pain::oni {

Status Bank::load() {
    std::unique_lock lock(_mutex);
    std::vector<std::string> paths;
    auto status = _store->for_each([&](const char* path) {
        paths.emplace_back(path);
    });
    if (!status.ok()) {
        return Status(PAIN_ERR_IO_ERROR, "Cannot enumerate chunks: %s", status.error_cstr());
    }
    // Opening a handle inside for_each would reenter the store's lock.
    std::map<ChunkID, ChunkPtr> recovered;
    for (const auto& path : paths) {
        ChunkID id;
        status = ChunkID::from_str(path, &id);
        if (!status.ok()) {
            return status;
        }
        if (path != id.to_string() || id.file_id().cluster_id() != _cluster_id) {
            return Status(PAIN_ERR_FAILED_PRECONDITION, "Unexpected chunk path '%s'", path.c_str());
        }
        ChunkPtr chunk;
        status = Chunk::recover({_oni_id}, _store, id, &chunk);
        if (!status.ok()) {
            return status;
        }
        recovered.emplace(id, std::move(chunk));
    }
    _chunks.swap(recovered);
    return Status::OK();
}

Status Bank::create_chunk(ChunkOptions options, const ChunkID& id, ChunkPtr* chunk) {
    if (chunk == nullptr || id.pg_id() == 0 || options.oni_id == 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Chunk output, ChunkID and Oni ID are required");
    }
    if (id.file_id().cluster_id() != _cluster_id || options.oni_id != _oni_id) {
        return Status(PAIN_ERR_STALE, "Create targets another cluster or Oni instance");
    }
    std::unique_lock lock(_mutex);
    if (auto it = _chunks.find(id); it != _chunks.end()) {
        if (it->second->options() != options) {
            return Status(PAIN_ERR_ALREADY_EXISTS, "Chunk already exists with different options");
        }
        *chunk = it->second;
        return Status::OK();
    }
    auto status = Chunk::create(options, _store, id, chunk);
    if (status.ok()) {
        _chunks.emplace(id, *chunk);
    }
    return status;
}

Status Bank::get_chunk(ChunkID chunk_id, ChunkPtr* chunk) {
    std::unique_lock lock(_mutex);
    auto it = _chunks.find(chunk_id);
    if (it == _chunks.end()) {
        return Status(PAIN_ERR_NOT_FOUND, "Chunk '%s' not found", chunk_id.to_string().c_str());
    }
    *chunk = it->second;
    return Status::OK();
}

Status Bank::remove_chunk(ChunkID chunk_id) {
    std::unique_lock lock(_mutex);
    auto it = _chunks.find(chunk_id);
    if (it == _chunks.end()) {
        return Status(PAIN_ERR_NOT_FOUND, "Chunk '%s' not found", chunk_id.to_string().c_str());
    }
    auto status = _store->remove(chunk_id.to_string().c_str()).get();
    if (!status.ok()) {
        return chunk_io_status(status, chunk_id);
    }
    _chunks.erase(it);
    return Status::OK();
}

bool Bank::list_chunk(ChunkID start, uint32_t limit, std::function<void(ChunkID)> cb) {
    std::unique_lock lock(_mutex);
    auto it = _chunks.lower_bound(start);
    for (uint32_t i = 0; i < limit && it != _chunks.end(); ++i, ++it) {
        cb(it->first);
    }
    return it != _chunks.end();
}

} // namespace pain::oni
