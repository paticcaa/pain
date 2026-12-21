add_target(yama_core
    FILES *.cc|main.cc
    LINKS pain::base pain::proto RocksDB::rocksdb
)

add_target(yama EXECUTABLE INSTALL
    GROUP pain-binary
    FILES main.cc
    LINKS yama_core pain::cluster
)

if(BUILD_TESTING)
    add_target(test_yama TEST
        FILES test/*.cc
        LINKS yama_core pain::cluster pain::pain
    )
endif()
