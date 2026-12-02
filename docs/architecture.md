# Python 运行架构

Symphony 把来源平台上的任务交给 AI 执行器，并根据可核实的事件跟踪交付。负责人在来源平台授权和验收，工作区中的 agent 完成任务，运行时记录两者之间发生的状态变化。配置示例和启动命令见 [README](../README.md)。

## 从一条 Issue 到一次执行

1. **装配。** 命令行加载服务清单或单仓工作流。`Service.load` 创建各平台实例，`make_runtime` 把平台、执行器、容量和 SQLite Journal 交给 Runtime。两处入口分别见 [cli.py](../symphony/cli.py) 和 [settings.py](../symphony/settings.py)。
2. **观察。** 平台监听变化并读取原生对象。对于版本化 Issue，适配器根据正文、标签历史、评论作者及时间建立任务约定和决定。平台把观察转换为带来源的事件；Runtime 校验作用域，Journal 将事件及监听游标持久化。[平台契约](../symphony/platform.py) · [仓库适配器](../symphony/tracker/repository.py) · [决定解析](../symphony/tracker/decisions.py)
3. **迁移与派工。** Journal 取出下一条事件和任务快照，调用 `advance(before, event, policy)`。满足就绪条件后，调度器可申请领取任务；消费领取事件时仍检查容量，迁移检查任务版本和当前阶段。一次有效迁移把任务版本推进一位。[生命周期](../symphony/lifecycle.py) · [调度](../symphony/runtime.py) · [事务](../symphony/journal.py)
4. **执行。** 状态变更与对应回调在同一事务中保存。事务提交后，Runtime 分发操作，执行器为该轮任务准备工作区、连接 agent 会话并处理其工具请求。执行进度和结果以事件返回。[执行器](../symphony/execution.py) · [会话协议](../symphony/transports.py)
5. **交付。** 对启用版本化验收的任务，交付清单引用具体产物。验收决定须来自约定的验收人并指向当前清单。符合自动关闭条件时，平台回调再核实原生事实并处理关闭。[决定应用](../symphony/lifecycle.py) · [关闭条件](../symphony/platform.py)

## 状态和责任归属

| 要回答的问题 | 事实或规则所在位置 |
|---|---|
| 哪个平台、哪类对象、哪次执行？ | [domain.py](../symphony/domain.py) 的 `SourceRef`、`TaskRef` 和 `Attempt`。工作任务、审查、父计划、计划成员共享事件模型。 |
| 为什么在等待？ | [lifecycle.py](../symphony/lifecycle.py) 根据约定、限制、待答问题、执行和交付证据计算阶段。查看阶段时一并查看这些字段。 |
| 跨仓任务受什么依赖约束？ | [plan.py](../symphony/plan.py) 描述依赖、输入和返工范围，[plan_native.py](../symphony/plan_native.py) 对接平台事实。 |
| 平台上实际发生了什么？ | [tracker/](../symphony/tracker/) 读取原生对象和操作凭证。任务快照、消费顺序及待执行动作由 [journal.py](../symphony/journal.py) 保存。 |

## 失败与恢复

`Journal.reduce_one` 在同一事务中消费输入、写入快照和历史、记录待执行动作。事务完成后进程退出，未完成的动作仍可从队列找回。远端请求可能已经生效而本地尚未收到响应，遇到这种情况，`Runtime.dispatch` 调用对应处理器的 `readback`，结合当前任务判断确认、延后、跳过或执行。SQLite 的原子性覆盖本地写入，远端重复执行风险需要每类动作的回读逻辑处理。[Journal](../symphony/journal.py) · [Runtime](../symphony/runtime.py)

## 扩展入口

新增平台从 `TaskPlatform` 入手；新增业务迁移从 `TaskEvent` 和 `advance` 入手；新增外部动作需定义触发条件、执行和结果回读。Judge 的候选位置及部署约束见 [ADR-004](../ADRs.md#adr-004)。当前调用链和配置中尚无 Judge。
