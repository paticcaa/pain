load('//:copts.bzl', 'PAIN_COPTS', 'PAIN_LINKOPTS', 'PAIN_TEST_COPTS')

cc_library(
    name = "asura_core",
    srcs = glob(["*.h", "*.cc"], exclude = ["main.cc"]),
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    deps = [
        "//protocols/pain/proto:cc_pain_asura_proto",
        "//src/base:pain_base",
        "//src/common:cluster",
        "//src/common:pain_common",
    ],
)

cc_binary(
    name = "asura",
    srcs = ["main.cc"],
    copts = PAIN_COPTS,
    linkopts = PAIN_LINKOPTS,
    deps = [":asura_core"],
    visibility = ["//visibility:public"],
)

cc_test(
    name = "test_asura",
    srcs = glob(["test/*.cc"]),
    copts = PAIN_TEST_COPTS,
    linkopts = PAIN_LINKOPTS,
    linkstatic = True,
    deps = [
        ":asura_core",
        "@googletest//:gtest_main",
    ],
)
