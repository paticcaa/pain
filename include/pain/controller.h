#pragma once

#include <butil/iobuf.h>
#include <google/protobuf/service.h>

namespace pain {

class ControllerImpl;

/// Per-call settings and attachment buffers. Use a fresh controller for each call and do not copy it.
class Controller : public google::protobuf::RpcController {
public:
    /// Create a controller with empty request and response buffers.
    Controller();

    /// Release the buffers. References to them expire with the controller.
    ~Controller() override;

    /// @internal
    void Reset() override;
    /// @internal
    bool Failed() const override;
    /// @internal
    std::string ErrorText() const override;
    /// @internal
    void StartCancel() override;
    /// @internal
    void SetFailed(const std::string& reason) override;
    /// @internal
    bool IsCanceled() const override;
    /// @internal
    void NotifyOnCancel(google::protobuf::Closure* callback) override;
    /// @internal
    uint32_t error_code() const;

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
    ControllerImpl* _impl;
};

} // namespace pain
