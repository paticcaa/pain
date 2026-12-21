add_target(pain
    INSTALL
    ALIAS pain::pain
    GROUP pain-sdk
    FILES *.cc
    LINKS
        PUBLIC pain::base pain::proto unofficial::brpc::brpc
        PRIVATE pain::yama_sdk pain::asura_sdk
    INCLUDES "$<INSTALL_INTERFACE:include>"
)
target_compile_features(pain PUBLIC cxx_std_23)

if(BUILD_TESTING)
    add_target(test_pain TEST
        FILES test/*.cc
        LINKS pain::pain pain::cluster pain::asura_sdk
    )
endif()
