add_target(pain_proto
    INSTALL
    ALIAS pain::proto
    GROUP pain-sdk
    FILES
        pain/proto/errno.proto
        pain/proto/common.proto
        pain/proto/pain.proto
        pain/proto/yama.proto
        pain/proto/asura.proto
    LINKS protobuf::libprotobuf
)

install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/pain/proto/errno.pb.h"
    "${CMAKE_CURRENT_BINARY_DIR}/pain/proto/common.pb.h"
    "${CMAKE_CURRENT_BINARY_DIR}/pain/proto/pain.pb.h"
    DESTINATION include/pain/proto COMPONENT pain-sdk
)

if(NOT PAIN_SDK_ONLY)
    add_target(pain_server_proto
        ALIAS pain::server_proto
        FILES
            pain/proto/asura_store.proto
            pain/proto/oni.proto
            pain/proto/yama_store.proto
        LINKS pain::proto
    )
endif()
