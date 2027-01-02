#include "asura/asura.h"

#include <algorithm>
#include <utility>
#include "common/object_id_util.h"

namespace pain::asura {
namespace {
namespace store = proto::asura::store;

const proto::ChunkInfo* tail_of(const proto::FileInfo& file, int back = 0) {
    const int position = file.chunk_infos_size() - 1 - back;
    return position < 0 ? nullptr : &file.chunk_infos(position);
}

bool unsealed(const proto::ChunkInfo& chunk) {
    return chunk.state() != proto::CHUNK_STATE_SEALED;
}

struct LastChunk {
    explicit LastChunk(const store::NewChunkRequest& op) : index(op.last_chunk_index()) {}
    explicit LastChunk(const store::SealAndNewChunkRequest& op) :
        index(op.last_chunk_index()),
        seal(true),
        size(op.last_chunk_size()) {}

    bool matches(const proto::ChunkInfo* chunk) const {
        return chunk == nullptr ? index == -1 : std::cmp_equal(chunk->index(), index);
    }

    int64_t index;
    bool seal = false;
    uint64_t size = 0;
};

// A concurrent proposal may commit after the leader reads the file. Apply
// repeats the same check before using the proposed placement.
Status check_allocation(const proto::FileInfo& file, const LastChunk& last, const proto::ChunkInfo** existing) {
    if (last.index < -1 || last.index > UINT32_MAX) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid last chunk index");
    }
    if (file.type() != proto::FILE_TYPE_FILE) {
        return Status(PAIN_ERR_FAILED_PRECONDITION, "Expected a file");
    }
    const auto* tail = tail_of(file);
    if (!last.matches(tail)) {
        // A retry names the direct predecessor, which can be absent or have
        // a nonconsecutive index. Only the current unsealed tail is reusable.
        const auto* previous = tail_of(file, 1);
        if (tail == nullptr || !unsealed(*tail) || !last.matches(previous)) {
            return Status(PAIN_ERR_FAILED_PRECONDITION, "Chunk tail changed");
        }
        if (last.seal && (previous == nullptr || previous->length() != last.size)) {
            return Status(PAIN_ERR_FAILED_PRECONDITION, "Conflicting sealed length");
        }
        *existing = tail;
        return Status::OK();
    }
    if (last.seal) {
        if (tail == nullptr || !unsealed(*tail) || (tail->state() == proto::CHUNK_STATE_INIT && last.size != 0)) {
            return Status(PAIN_ERR_FAILED_PRECONDITION, "Cannot seal this tail at the requested length");
        }
        if (last.size > UINT64_MAX - file.size()) {
            return Status(PAIN_ERR_RESOURCE_EXHAUSTED, "File size overflow");
        }
    } else if (tail != nullptr && unsealed(*tail)) {
        return Status(PAIN_ERR_FAILED_PRECONDITION, "Chunk tail is not sealed");
    }
    if (tail != nullptr && tail->index() >= UINT32_MAX) {
        return Status(PAIN_ERR_RESOURCE_EXHAUSTED, "Chunk index exhausted");
    }
    return Status::OK();
}

template <typename Request>
common::ApplyResult apply_allocation(Namespace ns, const Request& request, proto::ChunkInfo* response) {
    const LastChunk last(request);
    proto::FileInfo file;
    auto loaded = ns.load_file(request.file_id(), &file);
    if (!loaded.status.ok()) {
        return loaded;
    }
    const proto::ChunkInfo* existing = nullptr;
    auto status = check_allocation(file, last, &existing);
    if (!status.ok()) {
        return {status};
    }
    if (existing != nullptr) {
        *response = *existing;
        return {};
    }

    const auto& next = request.next();
    const auto* tail = tail_of(file);
    const bool follows = tail != nullptr ? next.index() > tail->index() : next.index() == 0;
    if (!follows || next.index() > UINT32_MAX || next.state() != proto::CHUNK_STATE_INIT || next.length() != 0 ||
        next.offset() != file.size() + last.size) {
        return {Status(PAIN_ERR_INTERNAL, "Invalid chunk allocation plan"), true};
    }
    if (last.seal) {
        auto* old = file.mutable_chunk_infos(file.chunk_infos_size() - 1);
        old->set_state(proto::CHUNK_STATE_SEALED);
        old->set_length(last.size);
        file.set_size(next.offset());
    }
    *file.add_chunk_infos() = next;
    *response = next;
    return ns.save_file(file);
}

template <typename Request>
Status prepare(const common::Store& store,
               const FileID& id,
               PlacementPolicy* placement,
               Request* op,
               proto::ChunkInfo* result) {
    const LastChunk last(*op);
    op->clear_next();
    common::to_proto(id, op->mutable_file_id());
    proto::FileInfo file;
    auto status = Namespace::read_file(store, op->file_id(), &file);
    if (!status.ok()) {
        return status;
    }
    const proto::ChunkInfo* existing = nullptr;
    status = check_allocation(file, last, &existing);
    if (!status.ok()) {
        return status;
    }
    if (existing != nullptr) {
        *result = *existing;
        return Status::OK();
    }

    if (placement == nullptr) {
        return Status(PAIN_ERR_UNAVAILABLE, "No placement policy configured");
    }
    PlacementGroup pg;
    status = placement->select_pg(id, &pg);
    if (!status.ok()) {
        return status;
    }
    if (pg.id == 0 || pg.id > ChunkID::kMaxPg) {
        return Status(PAIN_ERR_UNAVAILABLE, "Invalid placement group ID");
    }
    for (const auto& member : pg.members) {
        if (member.oni_id() == 0 || std::ranges::count(pg.members, member.oni_id(), &proto::Location::oni_id) != 1) {
            return Status(PAIN_ERR_UNAVAILABLE, "Expected three distinct Oni members");
        }
        if (member.disk_index() > UINT16_MAX) {
            return Status(PAIN_ERR_UNAVAILABLE, "Invalid disk index for Oni %u", member.oni_id());
        }
    }
    const auto* tail = tail_of(file);
    auto* next = op->mutable_next();
    next->set_index(tail != nullptr ? tail->index() + 1 : 0);
    next->set_offset(file.size() + last.size);
    next->set_pg_id(pg.id);
    next->set_pg_epoch(pg.epoch);
    next->set_state(proto::CHUNK_STATE_INIT);
    next->set_type(proto::CHUNK_TYPE_NORMAL);
    next->mutable_config()->set_replica_count(pg.members.size());
    for (uint32_t i = 0; i < pg.members.size(); ++i) {
        ChunkID chunk;
        status = ChunkID::make(id, next->index(), pg.id, i, &chunk);
        if (!status.ok()) {
            return status;
        }
        auto* replica = next->add_replicas();
        common::to_proto(chunk, replica->mutable_chunk_id());
        replica->mutable_location()->Swap(&pg.members[i]);
    }
    return Status::OK();
}

} // namespace

Status Asura::prepare_allocation(const FileID& id,
                                 PlacementPolicy* placement,
                                 store::NewChunkRequest* op,
                                 proto::ChunkInfo* result) const {
    return prepare(committed_store(), id, placement, op, result);
}

Status Asura::prepare_allocation(const FileID& id,
                                 PlacementPolicy* placement,
                                 store::SealAndNewChunkRequest* op,
                                 proto::ChunkInfo* result) const {
    return prepare(committed_store(), id, placement, op, result);
}

common::ApplyResult
Asura::execute(Namespace ns, const store::NewChunkRequest& request, store::NewChunkResponse* response) {
    return apply_allocation(ns, request, response->mutable_chunk_info());
}

common::ApplyResult
Asura::execute(Namespace ns, const store::SealAndNewChunkRequest& request, store::SealAndNewChunkResponse* response) {
    return apply_allocation(ns, request, response->mutable_chunk_info());
}

common::ApplyResult
Asura::execute(Namespace ns, const store::CheckInChunkRequest& request, store::CheckInChunkResponse* response) {
    proto::FileInfo file;
    auto loaded = ns.load_file(request.file_id(), &file);
    if (!loaded.status.ok()) {
        return loaded;
    }
    if (file.type() != proto::FILE_TYPE_FILE || file.chunk_infos().empty()) {
        return {Status(PAIN_ERR_FAILED_PRECONDITION, "Expected a file with a tail")};
    }
    auto* tail = file.mutable_chunk_infos(file.chunk_infos_size() - 1);
    if (tail->index() != request.chunk_index() || !unsealed(*tail)) {
        return {Status(PAIN_ERR_FAILED_PRECONDITION, "Expected the current unsealed tail")};
    }
    if (tail->state() == proto::CHUNK_STATE_OPEN) {
        *response->mutable_chunk_info() = *tail;
        return {};
    }
    tail->set_state(proto::CHUNK_STATE_OPEN);
    *response->mutable_chunk_info() = *tail;
    return ns.save_file(file);
}

} // namespace pain::asura
