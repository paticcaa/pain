# Pain 待办

- [ ] 下一项任务是梳理 SDK 错误码。核对 [协议错误码](protocols/pain/proto/errno.proto)、
  服务端返回值、[C++ Status](include/pain/status.h) 和 [Controller](include/pain/controller.h)
  的传递关系，明确可重试条件以及 C、Python、Rust 的映射方式，补齐测试和 API 文档。
