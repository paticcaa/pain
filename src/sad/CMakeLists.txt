add_target(sad EXECUTABLE INSTALL
    GROUP pain-binary
    FILES *.cc
    LINKS
        pain::base
        pain::server_proto
        pain::yama_sdk
        unofficial::braft::braft
        nlohmann_json::nlohmann_json
        argparse::argparse
)
