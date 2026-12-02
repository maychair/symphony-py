# 核心包

- 追踪状态时，从 [domain.py](domain.py) 的 `TaskEvent`、`Task` 和 `Transition` 入手。迁移规则由 [lifecycle.advance](lifecycle.py) 计算。为新分支同时检查过期事件和重复投递的结果。
- 产生外部动作时，检查 [runtime.py](runtime.py) 的回调选择与分发，以及 [journal.py](journal.py) 的事务。让迁移描述待执行动作，在事务提交后执行；为结果未知的动作定义回读方式。
- 切换已有执行工具时，按 [README](../README.md) 修改仓库外的执行配置。实现新适配器时，从 [ExecutionAdapter 和 Session](execution_adapter.py) 入手，工具特有的输出在适配器内翻译。提交授权与停止凭证回读见 [WorkerExecution](execution.py)，设计依据见 [ADR-006](../ADRs.md#adr-006)。
