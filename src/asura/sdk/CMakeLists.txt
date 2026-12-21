add_target(pain_asura_sdk
    INSTALL
    ALIAS pain::asura_sdk
    GROUP pain-sdk
    FILES *.cc
    LINKS pain::base pain::proto unofficial::braft::braft
)
