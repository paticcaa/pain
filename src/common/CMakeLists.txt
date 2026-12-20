add_target(pain_cluster
    ALIAS pain::cluster
    FILES cluster/*.cc
    LINKS
        PUBLIC pain::base pain::proto
        PRIVATE pain::yama_sdk
)

add_target(pain_store
    ALIAS pain::store
    FILES *.cc
    LINKS
        PUBLIC pain::base pain::proto Boost::smart_ptr RocksDB::rocksdb
        PRIVATE unofficial::braft::braft
)

add_target(pain_rsm
    ALIAS pain::rsm
    FILES rsm/*.cc
    LINKS pain::base Boost::smart_ptr magic_enum::magic_enum unofficial::braft::braft
)

if(BUILD_TESTING)
    add_target(test_pain_common TEST
        FILES test/*.cc
        LINKS pain::store
    )
endif()
