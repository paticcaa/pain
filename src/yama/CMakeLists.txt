add_target(yama_core
    FILES *.cc|main.cc
    LINKS pain::cluster pain::store pain::rsm pain::server_proto
        opentelemetry-cpp::logs opentelemetry-cpp::otlp_http_log_record_exporter
)

add_target(yama EXECUTABLE INSTALL
    GROUP pain-binary
    FILES main.cc
    LINKS yama_core
)

if(BUILD_TESTING)
    add_target(test_yama TEST
        FILES test/*.cc
        LINKS yama_core pain::pain
    )
endif()
