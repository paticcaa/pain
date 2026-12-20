add_target(oni_core
    FILES *.cc|main.cc
    LINKS pain::base pain::server_proto Boost::intrusive Boost::smart_ptr
)

add_target(oni EXECUTABLE INSTALL
    GROUP pain-binary
    FILES main.cc
    LINKS oni_core pain::cluster
)

if(BUILD_TESTING)
    add_target(test_oni TEST
        FILES test/*.cc
        LINKS oni_core
    )
endif()
