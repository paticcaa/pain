---
name: pain-rinne-ui
description: 设计、开发、修改或评审 Pain 的 Rinne Web 控制台界面时使用。查阅 Figma 工程中的最新设计，指导 pctl/web 的实现与验收。
---

# Rinne UI 开发与评审

[Rinne 界面规范和使用指南（Figma）](https://www.figma.com/design/kQrZSWXDcE3epXUflh65nw?node-id=22-2) 是视觉与交互规范的唯一来源。仓库不另存规范正文、设计变量导出或画板截图。

1. 从工程目录定位本次涉及的页面和组件，查看当前变量、样式、组件变体及原型交互。根据本次需求与实际接口确定功能范围。
2. 实现时复用 [pctl/web/assets](../../../pctl/web/assets) 中的公共样式和组件。改文案时同步维护 `zh-CN.js` 和 `en.js`。Figma 仅用于设计和核对，控制台运行时保持独立。
3. 验收时对照相关画板和原型，检查桌面与窄屏、中英文、键盘操作和轮询刷新。交互变更同步维护[浏览器用例](../../../pctl/tests/browser.cjs)，按 [pain-test](../pain-test/SKILL.md) 执行适用的回归验证。

无法访问 Figma 或缺少对应设计时，说明哪些细节尚未核实。用户要求更新设计规范时，在原工程中维护。
