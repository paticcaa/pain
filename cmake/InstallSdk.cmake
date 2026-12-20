include(CMakePackageConfigHelpers)

install(DIRECTORY "${PROJECT_SOURCE_DIR}/include/pain"
    DESTINATION include COMPONENT pain-sdk FILES_MATCHING PATTERN "*.h")

set(config_dir lib/cmake/pain)
configure_package_config_file(
    "${CMAKE_CURRENT_LIST_DIR}/pain-config.cmake.in"
    "${CMAKE_CURRENT_BINARY_DIR}/pain-config.cmake"
    INSTALL_DESTINATION "${config_dir}"
)
write_basic_package_version_file("${CMAKE_CURRENT_BINARY_DIR}/pain-config-version.cmake"
    COMPATIBILITY SameMinorVersion)
install(EXPORT pain-sdk NAMESPACE pain:: FILE pain-targets.cmake DESTINATION "${config_dir}" COMPONENT pain-sdk)
install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/pain-config.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/pain-config-version.cmake"
    DESTINATION "${config_dir}" COMPONENT pain-sdk
)
