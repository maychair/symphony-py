# 维护 Symphony

Symphony 的当前实现是 Python，Elixir 版本已退役。追踪服务行为从 [cli.run](symphony/cli.py) 和 [Service.make_runtime](symphony/settings.py) 开始。运行方法和最小本地任务见 [README](README.md)。

- 改派工、等待、验收或故障恢复前，沿[架构文档](docs/architecture.md)找到负责该行为的模块。修改核心包时参照 [symphony/AGENTS.md](symphony/AGENTS.md)。
- 接入平台或修改评论、标签、回读时，再读 [tracker 指引](symphony/tracker/AGENTS.md)。
- 修改状态归属、授权或持久化契约前，查阅 [ADRs.md](ADRs.md)。其中的提案单独标记；描述当前能力时以实现为据。
- 改循环或重试时，按 [ADR-005](ADRs.md#adr-005) 核对退出条件、可配置次数上限和耗尽后的行为。
- 验证行为时，按 README 的开发步骤运行 `uv run --locked pytest -q`。检查任务装配可用示例工作流的 `--preflight` 命令。
