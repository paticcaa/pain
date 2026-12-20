add_target(pain_demo EXECUTABLE
    FILES pain_demo/demo.cc
    LINKS pain::pain
)

if(NOT PAIN_BUILD_HARDWARE_EXAMPLES)
    return()
endif()

find_package(unofficial-isal CONFIG REQUIRED)
find_package(unofficial-spdk CONFIG REQUIRED)

add_target(dpdk_hello_world EXECUTABLE
    FILES dpdk_hello_world/main.cc
    LINKS unofficial::spdk::dpdk
)
add_target(ec_demo EXECUTABLE
    FILES ec/ec_demo.c
    LINKS unofficial::isal::isal
)
add_target(spdk_nvme_hello_world EXECUTABLE
    FILES spdk/main.c
    LINKS unofficial::spdk::nvme
)
add_target(nvmf_tgt EXECUTABLE
    FILES nvmf_tgt/main.c
    LINKS unofficial::spdk::nvmf
)
