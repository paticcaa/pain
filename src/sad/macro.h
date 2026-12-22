#pragma once

#include <boost/preprocessor/cat.hpp>

#define EXECUTE(...)                                                                                                   \
    static struct BOOST_PP_CAT(Registration, __LINE__) {                                                               \
        BOOST_PP_CAT(Registration, __LINE__)() {                                                                       \
            __VA_ARGS__;                                                                                               \
        }                                                                                                              \
    } BOOST_PP_CAT(g_registration_, __LINE__)

#define REGISTER(cmd, parent, ...)                                                                                     \
    EXECUTE(static argparse::ArgumentParser s_parser(format_command(#cmd)); parent.add_subparser(s_parser);            \
            s_parser.add_parents(parent);                                                                              \
            (__VA_ARGS__)(s_parser))

#define COMMAND(name)                                                                                                  \
    Status name(argparse::ArgumentParser&);                                                                            \
    EXECUTE(add(#name, name));                                                                                         \
    Status name(argparse::ArgumentParser& args)

#define SPAN_1_ARGS(span)                                                                                              \
    auto tracer = pain::get_tracer("sad");                                                                             \
    auto span = tracer->StartSpan(__func__);                                                                           \
    auto scope = tracer->WithActiveSpan(span);                                                                         \
    span->SetAttribute("signature", __PRETTY_FUNCTION__);

#define SPAN_2_ARGS(span, name)                                                                                        \
    auto tracer = pain::get_tracer("sad");                                                                             \
    auto span = tracer->StartSpan(name);                                                                               \
    auto scope = tracer->WithActiveSpan(span);

#define GET_3TH_ARG(arg1, arg2, arg3, ...) arg3

#define SPAN_MACRO_CHOOSER(...) GET_3TH_ARG(__VA_ARGS__, SPAN_2_ARGS, SPAN_1_ARGS, )

#define SPAN(...) SPAN_MACRO_CHOOSER(__VA_ARGS__)(__VA_ARGS__)
