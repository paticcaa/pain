load('//:copts.bzl', 'PAIN_COPTS', 'PAIN_LINKOPTS', 'PAIN_TEST_COPTS')

cc_library(
    name = "yama_core",
    srcs = glob(["*.h", "*.cc"], exclude = ["main.cc"]),
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    deps = [
        "//protocols/pain/proto:cc_pain_yama_proto",
        "//src/base:pain_base",
        "//src/common:pain_common",
    ],
)

cc_binary(
    name = "yama",
    srcs = ["main.cc"],
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    deps = [":yama_core"],
    visibility = ["//visibility:public"],
)

cc_test(
    name = "test_yama",
    srcs = glob(["test/*.cc"]),
    copts = PAIN_TEST_COPTS,
    linkopts = PAIN_LINKOPTS,
    linkstatic = True,
    deps = [
        ":yama_core",
        "//src/pain:pain_core",
        "@googletest//:gtest_main",
    ],
)
