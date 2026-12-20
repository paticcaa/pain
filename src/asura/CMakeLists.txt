add_target(asura_core
    FILES *.cc|main.cc
    LINKS pain::cluster pain::store pain::rsm pain::server_proto
)

add_target(asura EXECUTABLE INSTALL
    GROUP pain-binary
    FILES main.cc
    LINKS asura_core
)

if(BUILD_TESTING)
    add_target(test_asura TEST
        FILES test/*.cc mock/*.cc
        LINKS asura_core pain::asura_sdk
    )
endif()
