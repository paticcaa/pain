#include "oni/chunk.h"
#include <butil/big_endian.h>
#include <fcntl.h>
#include <pain/base/plog.h>
#include <cerrno>
#include <format>
#include <mutex>
#include <system_error>
#include "oni/file_handle.h"
#include "oni/macro.h"

namespace pain::oni {
namespace {
// Only the filename uses hex. The record holds the exact wire bytes after
// the format version and the owning server number, both in network order.
constexpr size_t kPrefixSize = 2 * sizeof(uint32_t);
constexpr size_t kHeaderSize = kPrefixSize + ChunkID::kSize;

std::string header(const ChunkOptions& options, const ChunkID& id) {
    std::string bytes(kPrefixSize, '\0');
    butil::WriteBigEndian(bytes.data(), kObjectIdVersion);
    butil::WriteBigEndian(bytes.data() + sizeof(uint32_t), options.oni_id);
    bytes.append(id.as_bytes());
    return bytes;
}
} // namespace

Status chunk_io_status(const Status& status, const ChunkID& id) {
    if (status.ok()) {
        return Status::OK();
    }
    const int error = status.error_code();
    auto code = PAIN_ERR_IO_ERROR;
    if (error == ENOSPC || error == EDQUOT || error == ENOMEM) {
        code = PAIN_ERR_RESOURCE_EXHAUSTED;
    } else if (error == EEXIST) {
        code = PAIN_ERR_ALREADY_EXISTS;
    }
    return Status(code,
                  std::format("Chunk '{}': {} (errno={}, {})",
                              id.to_string(),
                              status.error_str(),
                              error,
                              std::generic_category().message(error)));
}

Status Chunk::append(const IOBuf& buf, uint64_t offset) {
    SPAN(span);
    std::unique_lock lock(_mutex);
    if (_state == ChunkState::kSealed) {
        return Status(PAIN_ERR_FAILED_PRECONDITION, "chunk is sealed");
    }

    if (offset < _size) {
        return Status(PAIN_ERR_INVALID_ARGUMENT,
                      std::format("invalid offset at {}@{}, current size:{}", offset, buf.size(), _size));
    }

    if (offset != _size) {
        AppendRequestPtr rq(new AppendRequest());
        rq->offset = offset;
        rq->buf = buf;
        rq->chunk = this;
        rq->start = butil::cpuwide_time_ns();
        rq->span = span;
        constexpr uint64_t kTimeoutUs = 5 * 1000 * 1000; // 5s
        auto abstime = butil::microseconds_from_now(kTimeoutUs);

        // add ref to prevent rq from being destroyed before the timer callback is called
        intrusive_ptr_add_ref(rq.get());
        const auto timer_error = bthread_timer_add(
            &rq->timer,
            abstime,
            [](void* arg) {
                AppendRequestPtr rq(static_cast<AppendRequest*>(arg), false);
                auto root_scope = Tracer::WithActiveSpan(rq->span);
                SPAN(span, "timeout");
                std::unique_lock lock(rq->chunk->_mutex);
                if (rq->promise.is_ready()) {
                    PLOG_DEBUG(("desc", "append request is ready"));
                    return;
                }
                rq->unlink();
                rq->promise.set_value(Status(PAIN_ERR_TIMEOUT,
                                             std::format("Timed out waiting for offset {}@{}, current size:{}",
                                                         rq->offset,
                                                         rq->buf.size(),
                                                         rq->chunk->_size)));
            },
            rq.get());
        if (timer_error != 0) {
            intrusive_ptr_release(rq.get());
            return Status(timer_error, "Cannot schedule append timeout");
        }

        _append_request_queue.insert(*rq);
        lock.unlock();
        auto status = rq->promise.get_future().get();
        rq->end = butil::cpuwide_time_ns();

        return status;
    }

    auto status = chunk_io_status(_fh->append(kHeaderSize + offset, buf).get(), _chunk_id);

    if (!status.ok()) {
        return status;
    }

    _size += buf.size();

    while (!_append_request_queue.empty()) {
        auto it = _append_request_queue.begin();
        auto rq = &*it;
        if (rq->offset < _size) {
            rq->unlink();
            if (!rq->promise.is_ready()) {
                rq->promise.set_value(
                    Status(PAIN_ERR_INVALID_ARGUMENT,
                           std::format("invalid offset at {}@{}, current size:{}", rq->offset, rq->buf.size(), _size)));
            }
        } else if (rq->offset == _size) {
            auto status = chunk_io_status(_fh->append(kHeaderSize + rq->offset, rq->buf).get(), _chunk_id);
            if (status.ok()) {
                _size += rq->buf.size();
            }
            rq->unlink();
            if (!rq->promise.is_ready()) {
                rq->promise.set_value(status);
            }
        } else {
            break;
        }
    }
    return Status::OK();
}

Status Chunk::query_and_seal(uint64_t* length) {
    SPAN(span);
    if (length == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "length is nullptr");
    }
    std::lock_guard lock(_mutex);
    if (_state != ChunkState::kSealed) {
        auto status = chunk_io_status(_fh->seal().get(), _chunk_id);
        if (!status.ok()) {
            return status;
        }
        _state = ChunkState::kSealed;
        _fh.reset();
    }
    *length = _size;
    return Status::OK();
}

Status Chunk::read(uint64_t offset, uint64_t size, IOBuf* buf) const {
    SPAN(span);
    if (buf == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "buf is nullptr");
    }
    std::lock_guard lock(_mutex);
    if (offset > _size || size > _size - offset) {
        return Status(PAIN_ERR_INVALID_ARGUMENT,
                      std::format("read out of range, offset:{}, size:{}, current size:{}", offset, size, _size));
    }
    FileHandlePtr fh;
    auto status = _store->open(_chunk_id.to_string().c_str(), O_RDONLY, &fh).get();
    if (!status.ok()) {
        return chunk_io_status(status, _chunk_id);
    }
    return chunk_io_status(fh->read(kHeaderSize + offset, size, buf).get(), _chunk_id);
}

Status Chunk::create(const ChunkOptions& options, StorePtr store, const ChunkID& chunk_id, ChunkPtr* chunk) {
    SPAN(span);
    if (chunk == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "chunk is nullptr");
    }
    if (store == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "store is nullptr");
    }
    if (chunk_id.pg_id() == 0 || options.oni_id == 0) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Chunk and Oni identities are required");
    }
    auto c = ChunkPtr(new Chunk());
    c->_chunk_id = chunk_id;
    c->_options = options;
    c->_store = store;
    auto status = store->open(c->_chunk_id.to_string().c_str(), O_CREAT | O_RDWR | O_EXCL, &c->_fh).get();

    if (!status.ok()) {
        return chunk_io_status(status, chunk_id);
    }
    IOBuf record;
    record.append(header(options, chunk_id));
    status = c->_fh->append(0, record).get();
    if (!status.ok()) {
        store->remove(chunk_id.to_string().c_str()).get();
        return chunk_io_status(status, chunk_id);
    }
    c->_state = ChunkState::kOpen;
    *chunk = std::move(c);
    return Status::OK();
}

Status Chunk::recover(const ChunkOptions& options, StorePtr store, const ChunkID& chunk_id, ChunkPtr* chunk) {
    // Reads open their own handle. Release this one when verification finishes
    // so startup does not need an open descriptor for every recovered replica.
    FileHandlePtr fh;
    auto status = store->open(chunk_id.to_string().c_str(), O_RDONLY, &fh).get();
    if (!status.ok()) {
        return chunk_io_status(status, chunk_id);
    }
    uint64_t size = 0;
    status = fh->size(&size).get();
    if (!status.ok()) {
        return chunk_io_status(status, chunk_id);
    }
    if (size < kHeaderSize) {
        return Status(PAIN_ERR_IO_ERROR, "Truncated chunk header");
    }
    IOBuf record;
    status = fh->read(0, kHeaderSize, &record).get();
    if (!status.ok()) {
        return chunk_io_status(status, chunk_id);
    }
    const auto bytes = record.to_string();
    if (bytes.size() != kHeaderSize) {
        return Status(PAIN_ERR_IO_ERROR, "Short chunk header read");
    }
    uint32_t version = 0;
    butil::ReadBigEndian(bytes.data(), &version);
    if (version != kObjectIdVersion) {
        return Status(PAIN_ERR_UNIMPLEMENTED, "Unsupported chunk header version");
    }
    if (bytes != header(options, chunk_id)) {
        return Status(PAIN_ERR_FAILED_PRECONDITION, "Chunk header does not match the server or filename");
    }
    auto c = ChunkPtr(new Chunk());
    c->_chunk_id = chunk_id;
    c->_options = options;
    c->_store = std::move(store);
    c->_size = size - kHeaderSize;
    c->_state = ChunkState::kSealed;
    *chunk = std::move(c);
    return Status::OK();
}

} // namespace pain::oni
