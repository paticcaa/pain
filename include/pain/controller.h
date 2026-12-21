#pragma once

#include <butil/iobuf.h>
#include <google/protobuf/service.h>
#include <pain/status.h>
#include <memory>

namespace pain {

class ControllerImpl;

/// Per-call settings, attachments and result. Use one controller per in-flight call.
class Controller : public google::protobuf::RpcController {
public:
    Controller(const Controller&) = delete;
    Controller& operator=(const Controller&) = delete;
    /// Create a controller with empty request and response buffers.
    Controller();

    /// Release the buffers. References to them expire with the controller.
    ~Controller() override;

    /// After completion, clear the result and both buffers and restore the default settings.
    void Reset() override;
    /// @return Whether the call failed. Only use the response and its attachment on success.
    bool Failed() const override;
    /// @return The diagnostic message on failure or an empty string on success.
    std::string ErrorText() const override;
    /// @return The original error number on failure or zero on success.
    int error_code() const;

    /// @internal
    void StartCancel() override;
    /// @internal
    void SetFailed(const std::string& reason) override;
    /// @internal
    void set_status(const Status& status);
    /// @internal
    bool IsCanceled() const override;
    /// @internal
    void NotifyOnCancel(google::protobuf::Closure* callback) override;

    /// Store the requested timeout.
    /// @param timeout_us Timeout in microseconds.
    void set_timeout_us(int timeout_us);

    /// @return The configured timeout in microseconds, initially zero.
    int timeout_us() const;

    /// Store the direct I/O preference.
    /// @param direct_io Whether to request direct I/O.
    void set_direct_io(bool direct_io);

    /// @return The configured direct I/O preference, initially `true`.
    bool direct_io() const;

    /// @return A writable reference to the request buffer owned by this controller.
    butil::IOBuf& request_attachment();

    /// @return A reference to the response buffer owned by this controller.
    butil::IOBuf& response_attachment();

private:
    std::unique_ptr<ControllerImpl> _impl;
};

} // namespace pain
