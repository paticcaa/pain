#include "pain/controller.h"
#include <tuple>
#include "pain/controller_impl.h"

namespace pain {

Controller::Controller() : _impl(std::make_unique<ControllerImpl>()) {}

Controller::~Controller() = default;

void Controller::Reset() {
    *_impl = ControllerImpl{};
}

bool Controller::Failed() const {
    return !_impl->status().ok();
}

std::string Controller::ErrorText() const {
    return Failed() ? _impl->status().error_str() : std::string{};
}

void Controller::StartCancel() {}

void Controller::SetFailed(const std::string& reason) {
    set_status(Status(PAIN_ERR_UNKNOWN, reason));
}

void Controller::set_status(const Status& status) {
    _impl->set_status(status);
}

bool Controller::IsCanceled() const {
    return false;
}

void Controller::NotifyOnCancel(google::protobuf::Closure* callback) {
    std::ignore = callback;
}

int Controller::error_code() const {
    return _impl->status().error_code();
}

void Controller::set_timeout_us(int timeout_us) {
    _impl->set_timeout_us(timeout_us);
}

int Controller::timeout_us() const {
    return _impl->timeout_us();
}

void Controller::set_direct_io(bool direct_io) {
    _impl->set_direct_io(direct_io);
}

bool Controller::direct_io() const {
    return _impl->direct_io();
}

butil::IOBuf& Controller::request_attachment() {
    return _impl->request_attachment();
}

butil::IOBuf& Controller::response_attachment() {
    return _impl->response_attachment();
}

} // namespace pain
