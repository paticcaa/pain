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
