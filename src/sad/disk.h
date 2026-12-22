#pragma once

#include <charconv>
#include <ranges>
#include <argparse/argparse.hpp>
#include "common/disk.h"

namespace pain::sad {

inline Status parse_disks(const std::string& text, common::DiskList* disks) {
    for (auto part : text | std::views::split(',')) {
        std::string_view value(part);
        uint16_t index = 0;
        auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), index);
        if (error != std::errc{} || end != value.data() + value.size()) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Expected comma-separated disk numbers in [0, 65535]");
        }
        disks->Add()->set_index(index);
    }
    return disks->empty() ? Status(PAIN_ERR_INVALID_ARGUMENT, "Missing disk numbers") : Status::OK();
}

inline void disk_arguments(argparse::ArgumentParser& parser) {
    parser.add_description("Add disk numbers to this service");
    parser.add_argument("--cluster-id").required().scan<'u', uint32_t>();
    parser.add_argument("--oni-id").required().scan<'u', uint32_t>();
    parser.add_argument("--index").required().help("One or more disk numbers, e.g. 0,2,5");
}

template <class Request>
Status read_disks(argparse::ArgumentParser& args, Request* request) {
    request->set_cluster_id(args.get<uint32_t>("--cluster-id"));
    request->set_oni_id(args.get<uint32_t>("--oni-id"));
    return parse_disks(args.get<std::string>("--index"), request->mutable_disks());
}
} // namespace pain::sad
