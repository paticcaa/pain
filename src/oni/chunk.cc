#include "oni/chunk.h"
#include <fcntl.h>
#include <pain/base/plog.h>
#include <cerrno>
#include <format>
#include <mutex>
#include <system_error>
#include "oni/file_handle.h"
#include "oni/macro.h"

namespace pain::oni {

Status chunk_io_status(const Status& status, const ObjectId& id) {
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
                              id.str(),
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
        constexpr uint64_t timeout_us = 5 * 1000 * 1000; // 5s
        auto abstime = butil::microseconds_from_now(timeout_us);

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

    auto status = chunk_io_status(_fh->append(offset, buf).get(), _chunk_id);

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
            auto status = chunk_io_status(_fh->append(rq->offset, rq->buf).get(), _chunk_id);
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
    auto status = chunk_io_status(_fh->seal().get(), _chunk_id);
    if (!status.ok()) {
        return status;
    }
    status = chunk_io_status(_fh->size(length).get(), _chunk_id);
    if (!status.ok()) {
        return status;
    }
    _state = ChunkState::kSealed;
    return status;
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
    auto status = _store->open(_chunk_id.str().c_str(), O_RDONLY, &fh).get();
    if (!status.ok()) {
        return chunk_io_status(status, _chunk_id);
    }
    return chunk_io_status(fh->read(offset, size, buf).get(), _chunk_id);
}

Status Chunk::create(const ChunkOptions& options, StorePtr store, const ObjectId& chunk_id, ChunkPtr* chunk) {
    SPAN(span);
    if (chunk == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "chunk is nullptr");
    }
    if (store == nullptr) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "store is nullptr");
    }
    auto c = ChunkPtr(new Chunk());
    c->_chunk_id = chunk_id;
    c->_options = options;
    c->_store = store;
    auto status = store->open(c->_chunk_id.str().c_str(), O_CREAT | O_RDWR | O_EXCL, &c->_fh).get();

    if (!status.ok()) {
        return chunk_io_status(status, chunk_id);
    }
    c->_state = ChunkState::kOpen;
    status = c->_fh->size(&c->_size).get();

    if (!status.ok()) {
        return chunk_io_status(status, chunk_id);
    }

    *chunk = c;
    return Status::OK();
}

} // namespace pain::oni
