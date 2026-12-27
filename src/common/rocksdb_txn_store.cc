#include "common/rocksdb_txn_store.h"
#include <pain/base/plog.h>
#include <rocksdb/utilities/transaction.h>
#include <rocksdb/utilities/transaction_db.h>
#include "common/rocksdb_iterator.h"
#include "common/rocksdb_util.h"

#define PAIN_COMMON_ROCKSDB_TXN_KEY_VALUE_SEPARATOR "\1"

namespace pain::common {

RocksdbTxnStore::RocksdbTxnStore(rocksdb::Transaction* txn) : _txn(txn) {}

RocksdbTxnStore::~RocksdbTxnStore() {
    delete _txn;
}

Status RocksdbTxnStore::commit() {
    auto status = _txn->Commit();
    return convert_to_pain_status(status);
}

Status RocksdbTxnStore::rollback() {
    auto status = _txn->Rollback();
    return convert_to_pain_status(status);
}

std::string RocksdbTxnStore::make_key(std::string_view key, std::string_view field) const {
    return std::format("{}" PAIN_COMMON_ROCKSDB_TXN_KEY_VALUE_SEPARATOR "{}", key, field);
}

Status RocksdbTxnStore::hset(std::string_view key, std::string_view field, std::string_view value) {
    auto status = _txn->Put(make_key(key, field), value);
    return convert_to_pain_status(status);
}

Status RocksdbTxnStore::hget(std::string_view key, std::string_view field, std::string* value) const {
    rocksdb::Status status = _txn->Get(_read_options, make_key(key, field), value);
    return convert_to_pain_status(status);
}

Status RocksdbTxnStore::hdel(std::string_view key, std::string_view field) {
    auto status = _txn->Delete(make_key(key, field));
    if (!status.ok()) {
        return convert_to_pain_status(status);
    }
    return Status::OK();
}

Status RocksdbTxnStore::hlen(std::string_view key, size_t* len) const {
    auto it = hgetall(key);
    size_t size = 0;
    while (it->valid()) {
        it->next();
        ++size;
    }
    *len = size;
    return Status::OK();
}

std::shared_ptr<Store::Iterator> RocksdbTxnStore::hgetall(std::string_view key, std::string_view field_prefix) const {
    return std::make_shared<RocksdbIterator>(_txn->GetIterator(_read_options), make_key(key, {}), field_prefix);
}

bool RocksdbTxnStore::hexists(std::string_view key, std::string_view field) const {
    std::string value;
    auto status = hget(key, field, &value);
    return status.ok();
}

} // namespace pain::common

#undef PAIN_COMMON_ROCKSDB_TXN_KEY_VALUE_SEPARATOR
