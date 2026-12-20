cmake_minimum_required(VERSION 3.25)
project(pain_consumer LANGUAGES CXX)

find_package(pain CONFIG REQUIRED)
add_executable(client main.cc)
target_link_libraries(client PRIVATE pain::pain)

add_executable(base_client base.cc)
target_link_libraries(base_client PRIVATE pain::base)

# Compile the real demo against the installed headers, without a running cluster.
add_executable(pain_demo ../../src/examples/pain_demo/demo.cc)
target_link_libraries(pain_demo PRIVATE pain::pain)

enable_testing()
add_test(NAME sdk_client COMMAND client)
add_test(NAME base_client COMMAND base_client)
