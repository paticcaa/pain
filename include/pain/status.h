#pragma once

#include <butil/status.h>
#include <pain/proto/errno.pb.h>

namespace pain {

/// The result of a filesystem or pool operation. Check `status.ok()` before using output pointers.
/// On failure, branch on `status.error_code()` and use `status.error_str()` for diagnostics.
/// Pain uses codes 20000–29999 from `pain::ErrorCode`. RPC and system errors retain their original codes.
using Status = butil::Status;

} // namespace pain
