add_target(pain_base
    INSTALL
    ALIAS pain::base
    GROUP pain-sdk
    FILES *.cc
    LINKS
        PUBLIC
            pain::proto
            Boost::assert
            Boost::preprocessor
            unofficial::brpc::brpc
            fmt::fmt
            spdlog::spdlog
            gflags::gflags
            glog::glog
            opentelemetry-cpp::api
        PRIVATE
            opentelemetry-cpp::trace
            opentelemetry-cpp::otlp_http_exporter
            opentelemetry-cpp::ostream_span_exporter
    INCLUDES
        "$<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>"
        "$<BUILD_INTERFACE:${UUID_V4_INCLUDE_DIR}>"
        "$<INSTALL_INTERFACE:include>"
    OPTION PUBLIC -mavx2
)
target_compile_features(pain_base PUBLIC cxx_std_23)

if(BUILD_TESTING)
    add_target(test_pain_base TEST
        FILES test/*.cc
        LINKS pain::base
    )
endif()
