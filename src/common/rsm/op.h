#pragma once
#include <pain/base/types.h>
#include <atomic>
#include <cstdint>
#include <fmt/format.h>
#include <boost/intrusive_ptr.hpp>
#include <magic_enum/magic_enum.hpp>
#include "common/rsm/apply_result.h"

#define DEFINE_RSM_OP(code, name, need_apply) k##name = ((code << 1) | (need_apply ? 1 : 0))

namespace pain::common {

constexpr bool need_apply(uint32_t type) {
    return (type & 1) == 1;
}

struct OpMeta {
    int32_t version; // op version
    uint32_t type;
    uint64_t timestamp;
    uint32_t size;
    char reserved[40]; // NOLINT(readability-magic-numbers)
};

static_assert(sizeof(OpMeta) == 64, "OpMeta size must be 64byte"); // NOLINT(readability-magic-numbers)

class Op;
using OpPtr = boost::intrusive_ptr<Op>;
class Op {
public:
    Op() = default;
    virtual ~Op() = default;
    virtual uint32_t type() const = 0;
    virtual void apply(int64_t expected_term) = 0;
    virtual ApplyResult on_apply(int64_t index) = 0;
    virtual void on_finish(Status status) = 0;
    virtual void encode(IOBuf* buf) = 0;
    virtual bool decode(IOBuf* buf) = 0;

private:
    std::atomic<int> _use_count = 0;
    friend void intrusive_ptr_add_ref(Op* op) {
        ++op->_use_count;
    }
    friend void intrusive_ptr_release(Op* op) {
        if (op->_use_count.fetch_sub(1) == 1) {
            delete op;
        }
    }
};

class Rsm;
using RsmPtr = boost::intrusive_ptr<Rsm>;

void encode(int32_t version, OpPtr op, IOBuf* buf);
OpPtr decode(IOBuf* buf, std::move_only_function<OpPtr(int32_t, uint32_t, IOBuf*)> decode);

} // namespace pain::common
