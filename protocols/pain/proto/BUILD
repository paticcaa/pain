proto_library(
    name = "pain_common_proto",
    srcs = ["common.proto"],
    strip_import_prefix = "/protocols",
    visibility = ["//visibility:public"],
)

proto_library(
    name = "pain_asura_proto",
    srcs = ["asura.proto", "asura_store.proto"],
    deps = [":pain_common_proto"],
    strip_import_prefix = "/protocols",
)

proto_library(
    name = "pain_oni_proto",
    srcs = ["oni.proto"],
    deps = [":pain_common_proto"],
    strip_import_prefix = "/protocols",
)

proto_library(
    name = "pain_yama_proto",
    srcs = ["yama.proto"],
    deps = [":pain_common_proto"],
    strip_import_prefix = "/protocols",
)

proto_library(
    name = "pain_proto",
    srcs = ["pain.proto"],
    deps = [":pain_common_proto"],
    strip_import_prefix = "/protocols",
)

proto_library(
    name = "pain_errno_proto",
    srcs = ["errno.proto"],
    strip_import_prefix = "/protocols",
)

cc_proto_library(
    name = "cc_pain_common_proto",
    deps = [
        ":pain_common_proto",
    ],
    visibility = ["//visibility:public"],
)

cc_proto_library(
    name = "cc_pain_asura_proto",
    deps = [":pain_asura_proto"],
    visibility = ["//visibility:public"],
)

cc_proto_library(
    name = "cc_pain_oni_proto",
    deps = [":pain_oni_proto"],
    visibility = ["//visibility:public"],
)

cc_proto_library(
    name = "cc_pain_yama_proto",
    deps = [":pain_yama_proto"],
    visibility = ["//visibility:public"],
)

cc_proto_library(
    name = "cc_pain_proto",
    deps = [":pain_proto"],
    visibility = ["//visibility:public"],
)

cc_proto_library(
    name = "cc_pain_errno_proto",
    deps = [":pain_errno_proto"],
    visibility = ["//visibility:public"],
)
