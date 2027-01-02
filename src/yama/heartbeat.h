#pragma once

#include <chrono>
#include <thread>
#include "yama/yama_service_impl.h"

namespace pain::yama {

std::jthread start_heartbeats(YamaServiceImpl::Leader leader, std::chrono::milliseconds interval);
} // namespace pain::yama
