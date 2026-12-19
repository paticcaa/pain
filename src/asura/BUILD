load('//:copts.bzl', 'PAIN_COPTS', 'PAIN_LINKOPTS', 'PAIN_TEST_COPTS')

LSAN_SRCS = select({
    "//:debug_build": ["lsan_suppressions.cc"],
    "//conditions:default": [],
})

cc_binary(
    name = "asura",
    srcs = ["main.cc"] + LSAN_SRCS,
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    deps = [
        "//src/base:pain_base",
        "//src/common:pain_common",
        "//src/asura:asura_core",
        "@brpc",
        "@braft",
    ],
    visibility = ["//visibility:public"],
)

cc_library(
    name = "asura_core",
    srcs = glob(["*.cc", "*.h"], exclude = ["main.cc", "lsan_suppressions.cc"]),
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    deps = [
        "//src/base:pain_base",
        "//src/common:pain_common",
        "//protocols/pain/proto:cc_pain_asura_proto",
        "@brpc",
        "@braft",
        "@rocksdb",
        "@boost.smart_ptr",
        "@magic_enum",
    ],
)

cc_library(
    name = "asura_sdk",
    srcs = glob(["sdk/*.cc", "sdk/*.h"]),
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    visibility = ["//visibility:public"],
    deps = [
        "//src/base:pain_base",
        "//protocols/pain/proto:cc_pain_asura_proto",
        "@brpc",
        "@braft",
    ],
)

cc_library(
    name = "mock_asura",
    srcs = glob(["mock/*.cc", "mock/*.h"]),
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    deps = [
        "//src/asura:asura_core",
        "//src/asura:asura_sdk",
    ],
)

cc_test(
    name = "test_asura",
    srcs = glob(["test/*.cc"]) + LSAN_SRCS,
    copts = PAIN_TEST_COPTS,
    linkopts = PAIN_LINKOPTS,
    linkstatic = True,
    deps = [
        "//src/asura:asura_core",
        "//src/asura:mock_asura",
        "@googletest//:gtest",
    ],
)
