#include "asura/mock/mock_asura.h"
#include <braft/cli.h>
#include <braft/route_table.h>
#include <pain/base/path.h>
#include <pain/base/plog.h>
#include <algorithm>
#include <cerrno>
#include <fmt/format.h>
#include <fmt/ranges.h>

namespace pain::asura::mock {

MockAsura::MockAsura(PlacementPolicy* placement) :
    _placement(placement),
    _group("1-1-1"),
    _data_path("/tmp/asura_mock_data_XXXXXX"),
    _node_addrs({"127.0.0.1:8200", "127.0.0.1:8201", "127.0.0.1:8202"}),
    _do_not_remove_data_path(false) {
    _node_conf = fmt::format("{}", fmt::join(_node_addrs, ","));
    make_temp_dir_or_die(&_data_path);
    PLOG_INFO(("data_path", _data_path));

    auto node_size = _node_addrs.size();

    _asura_machine.resize(node_size);
    _data_paths.resize(node_size);

    for (size_t i = 0; i < node_size; i++) {
        _data_paths[i] = fmt::format("{}/{}", _data_path, i);
    }
    braft::rtb::update_configuration(_group, _node_conf);
}

MockAsura::~MockAsura() {
    stop();
    if (!_do_not_remove_data_path) {
        std::filesystem::remove_all(_data_path);
    }
}

Status MockAsura::start() {
    PLOG_INFO(("desc", "start")("node_count", _asura_machine.size()));
    for (size_t i = 0; i < _asura_machine.size(); i++) {
        auto status = start(i);
        if (!status.ok()) {
            return status;
        }
    }
    return Status::OK();
}

Status MockAsura::start(int index) {
    PLOG_INFO(("desc", "start")("index", index));
    _asura_machine[index] =
        std::make_unique<AsuraMachine>(index + 1, _data_paths[index], _group, _node_addrs[index], _node_addrs);
    return _asura_machine[index]->start(_placement);
}

void MockAsura::stop(int index) {
    if (_asura_machine[index]) {
        PLOG_INFO(("desc", "stop")("index", index));
        _asura_machine[index]->stop();
        _asura_machine[index].reset();
    }
}

void MockAsura::stop() {
    PLOG_INFO(("desc", "stop"));
    for (size_t i = 0; i < _asura_machine.size(); i++) {
        stop(i);
    }
}

Status MockAsura::wait_for_leader(std::string* addr, int timeout_ms) {
    PLOG_INFO(("desc", "wait_for_leader")("timeout_ms", timeout_ms));
    constexpr int kSleepIntervalMs = 500;
    for (int i = 0; i < timeout_ms / kSleepIntervalMs; i++) {
        // braft can announce a leader before on_leader_start runs. Wait for
        // the same readiness signal that Asura reports to Yama.
        braft::PeerId leader;
        if (braft::rtb::refresh_leader(_group, kSleepIntervalMs).ok() &&
            braft::rtb::select_leader(_group, &leader) == 0 &&
            std::ranges::any_of(_asura_machine, [&leader](const auto& machine) {
                return machine && machine->reports_leader(leader);
            })) {
            *addr = leader.to_string();
            return Status::OK();
        }
        bthread_usleep(kSleepIntervalMs * 1000); // NOLINT(readability-magic-numbers)
    }
    return Status(ENODEV, "No ready leader for %s", _group.c_str());
}

Status MockAsura::snapshot(int index) {
    PLOG_INFO(("desc", "snapshot")("index", index));
    return braft::cli::snapshot(_group, _node_addrs[index], braft::cli::CliOptions());
}

Status MockAsura::snapshot() {
    PLOG_INFO(("desc", "snapshot"));
    for (size_t i = 0; i < _asura_machine.size(); i++) {
        auto status = snapshot(i);
        if (!status.ok()) {
            return status;
        }
    }
    return Status::OK();
}

} // namespace pain::asura::mock
