#include <fmt/format.h>
#include <argparse/argparse.hpp>

#include <pain/base/tracer.h>
#include <pain/base/types.h>
#include "sad/macro.h"

namespace pain::sad {
namespace oni {
Status execute(argparse::ArgumentParser& parser);
} // namespace oni

namespace asura {
Status execute(argparse::ArgumentParser& parser);
} // namespace asura

namespace yama {
Status execute(argparse::ArgumentParser& parser);
} // namespace yama

Status execute(argparse::ArgumentParser& parser) {
    if (parser.is_subcommand_used("oni")) {
        SPAN(span, "oni");
        return oni::execute(parser.at<argparse::ArgumentParser>("oni"));
    }

    if (parser.is_subcommand_used("asura")) {
        SPAN(span, "asura");
        return asura::execute(parser.at<argparse::ArgumentParser>("asura"));
    }

    if (parser.is_subcommand_used("yama")) {
        SPAN(span, "yama");
        return yama::execute(parser.at<argparse::ArgumentParser>("yama"));
    }
    std::cerr << parser;
    std::exit(1);
}

} // namespace pain::sad
