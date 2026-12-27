#pragma once
#include <rocksdb/options.h>
#include "common/rocksdb_txn_store.h"
#include "common/store.h"

namespace rocksdb {
class DB;
class TransactionDB;
} // namespace rocksdb
namespace pain::common {
class RocksdbStore;
using RocksdbStorePtr = boost::intrusive_ptr<RocksdbStore>;
class RocksdbStore : public Store {
public:
    RocksdbStore();
    ~RocksdbStore() override;

    static Status open(const char* data_path, RocksdbStorePtr* store);
    Status close() override;
    Status recover(const char* from) override;
    Status check_point(const char* to, std::vector<std::string>* files) override;

    Status hset(std::string_view key, std::string_view field, std::string_view value) override;
    Status hget(std::string_view key, std::string_view field, std::string* value) const override;
    Status hdel(std::string_view key, std::string_view field) override;
    Status hlen(std::string_view key, size_t* len) const override;
    std::shared_ptr<Iterator> hgetall(std::string_view key, std::string_view field_prefix = {}) const override;
    bool hexists(std::string_view key, std::string_view field) const override;

    std::shared_ptr<TxnStore> begin_txn() override;

private:
    std::string make_key(std::string_view key, std::string_view field) const;
    void open_or_die();
    std::string _data_path;
    rocksdb::DB* _db;
    rocksdb::TransactionDB* _txn_db;
    rocksdb::WriteOptions _write_options;
    rocksdb::ReadOptions _read_options;
};

} // namespace pain::common
