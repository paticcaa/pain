add_target(pain_yama_sdk
    INSTALL
    ALIAS pain::yama_sdk
    GROUP pain-sdk
    FILES *.cc
    LINKS pain::proto unofficial::brpc::brpc
)
