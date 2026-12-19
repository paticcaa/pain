#pragma once

#include <rocksdb/iterator.h>
#include "common/store.h"

namespace pain::common {

// RocksDB orders fields by their encoded key. Seek directly to the first
// matching field and stop before the next prefix, for DB and transaction reads.
class RocksdbIterator final : public Store::Iterator {
public:
    RocksdbIterator(rocksdb::Iterator* iter, std::string key_prefix, std::string_view field_prefix) :
        _iter(iter),
        _field_offset(key_prefix.size()),
        _prefix(std::move(key_prefix)) {
        _prefix.append(field_prefix);
        _iter->Seek(_prefix);
    }

    bool valid() override {
        return _iter->Valid() && _iter->key().starts_with(_prefix);
    }

    std::string_view key() override {
        return _iter->key().ToStringView();
    }

    std::string_view field() override {
        return key().substr(_field_offset);
    }

    std::string_view value() override {
        return _iter->value().ToStringView();
    }

    void next() override {
        _iter->Next();
    }

private:
    std::unique_ptr<rocksdb::Iterator> _iter;
    size_t _field_offset;
    std::string _prefix;
};

} // namespace pain::common
