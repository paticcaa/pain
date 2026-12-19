load('//:copts.bzl', 'PAIN_COPTS', 'PAIN_LINKOPTS', 'PAIN_TEST_COPTS')

LSAN_SRCS = select({
    "//:debug_build": ["lsan_suppressions.cc"],
    "//conditions:default": [],
})

cc_binary(
    name = "deva",
    srcs = ["main.cc"] + LSAN_SRCS,
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    deps = [
        "//src/base:pain_base",
        "//src/common:cluster",
        "//src/deva:deva_core",
        "@brpc",
        "@braft",
    ],
    visibility = ["//visibility:public"],
)

cc_library(
    name = "deva_core",
    srcs = glob(["*.cc", "*.h"], exclude = ["main.cc", "lsan_suppressions.cc"]),
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    deps = [
        "//src/base:pain_base",
        "//src/common:pain_common",
        "//src/common:cluster",
        "//protocols/pain/proto:cc_pain_deva_proto",
        "@brpc",
        "@braft",
        "@rocksdb",
        "@boost.smart_ptr",
        "@magic_enum",
    ],
)

cc_library(
    name = "deva_sdk",
    srcs = glob(["sdk/*.cc", "sdk/*.h"]),
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    visibility = ["//visibility:public"],
    deps = [
        "//src/base:pain_base",
        "//protocols/pain/proto:cc_pain_deva_proto",
        "@brpc",
        "@braft",
    ],
)

cc_library(
    name = "mock_deva",
    srcs = glob(["mock/*.cc", "mock/*.h"]),
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    deps = [
        "//src/deva:deva_core",
        "//src/deva:deva_sdk",
    ],
)

cc_test(
    name = "test_deva",
    srcs = glob(["test/*.cc"]) + LSAN_SRCS,
    copts = PAIN_TEST_COPTS,
    linkopts = PAIN_LINKOPTS,
    linkstatic = True,
    deps = [
        "//src/deva:deva_core",
        "//src/deva:mock_deva",
        "@googletest//:gtest",
    ],
)
