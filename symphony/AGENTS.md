# 核心包

- 追踪状态时，从 [domain.py](domain.py) 的 `TaskEvent`、`Task` 和 `Transition` 入手。迁移规则由 [lifecycle.advance](lifecycle.py) 计算。为新分支同时检查过期事件和重复投递的结果。
- 产生外部动作时，检查 [runtime.py](runtime.py) 的回调选择与分发，以及 [journal.py](journal.py) 的事务。让迁移描述待执行动作，在事务提交后执行；为结果未知的动作定义回读方式。
- 更换 AI 执行后端时，沿 [settings.py](settings.py) 的装配入口检查 [execution.py](execution.py) 和 [transports.py](transports.py)。worker 的提交、停止与负责人验收是不同事实，分别按对应事件核验。
