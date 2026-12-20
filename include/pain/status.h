#pragma once

#include <butil/status.h>
#include <fmt/format.h>

namespace pain {

/// The result of a filesystem or pool operation. Check `status.ok()` before using output pointers.
/// On failure, use `status.error_str()` to read the diagnostic message.
using Status = butil::Status;

} // namespace pain
