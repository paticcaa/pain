load('//:copts.bzl', 'PAIN_COPTS', 'PAIN_LINKOPTS', 'PAIN_TEST_COPTS')

cc_binary(
    name = "oni",
    srcs = ["main.cc"],
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    deps = [
        "//src/base:pain_base",
        "//src/common:pain_common",
        "//src/oni:oni_core",
        "@brpc",
    ],
    visibility = ["//visibility:public"],
)

cc_library(
    name = "oni_core",
    srcs = glob(["*.cc", "*.h"], exclude = ["main.cc"]),
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    deps = [
        "//src/base:pain_base",
        "//src/common:pain_common",
        "//protocols/pain/proto:cc_pain_oni_proto",
        "@brpc",
        "@boost.smart_ptr",
        "@boost.intrusive",
    ],
)


cc_test(
    name = "test_oni",
    srcs = glob(["test/*.cc"]),
    copts = PAIN_TEST_COPTS,
    linkopts = PAIN_LINKOPTS,
    linkstatic = True,
    deps = [
        ":oni_core",
        "@googletest//:gtest",
        "@googletest//:gtest_main",
    ],
)
