---
name: pain-rinne-ui
description: 设计、开发、修改或评审 Pain 的 Rinne Web 控制台界面时使用。查阅 Figma 工程中的最新设计，指导 pctl/web 的实现与验收。
---

# Rinne UI 开发与评审

直接使用以下 Figma 设计，避免在 Rinne 重复维护通用设计规范。

- [Dashboard Design System · Components](https://www.figma.com/design/oX0K2jDjWKjYkHTQTyQcvz?node-id=1246-28355) 提供配色、排版、导航、表格、表单与反馈组件。
- [SnowUI · Spacing, Size, Corner Radius](https://www.figma.com/design/ts9bZPmgIa54ieG2f3tEFy?node-id=60755-5540) 定义间距、尺寸与圆角。
- [Rinne 使用指南](https://www.figma.com/design/kQrZSWXDcE3epXUflh65nw?node-id=22-2) 维护 Pain 标志、运维组件、页面组合与交互原型。

1. 从对应组件和场景查看变量、样式、组件变体及原型交互。根据本次需求与实际接口确定功能范围。
2. Figma 中使用原库组件实例。控制台通过 [pctl/web/snow](../../../pctl/web/snow) 复用 SnowUI 的组件和图标，[pctl/web/assets](../../../pctl/web/assets) 负责业务视图和响应式布局。未接入统计接口的图表使用原始图形并标注示例数据。改文案时同步维护 `zh-CN.js` 和 `en.js`。
3. 验收时对照相关画板和原型，检查桌面与窄屏、中英文、键盘操作和轮询刷新。交互变更同步维护[浏览器用例](../../../pctl/tests/browser.cjs)，按 [pain-test](../pain-test/SKILL.md) 执行适用的回归验证。

无法访问 Figma 或缺少对应设计时，说明哪些细节尚未核实。业务设计在 Rinne 原工程中维护，仓库不另存规范正文、设计变量导出或画板截图。
