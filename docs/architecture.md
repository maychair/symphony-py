# Python 运行架构

Symphony 把来源平台上的任务交给 AI 执行器，并根据可核实的事件跟踪交付。负责人在来源平台授权和验收，工作区中的 agent 完成任务，运行时记录两者之间发生的状态变化。配置示例和启动命令见 [README](../README.md)。

## 组件与事件流

```mermaid
flowchart LR
    P["来源平台"] -->|观察与决定| R["Runtime"]
    R -->|入队、消费事件| J["SQLite Journal"]
    J -->|任务快照和事件| S["advance"]
    S -->|迁移结果| J
    J -->|已提交的待执行动作| R
    R -->|发布与回读| P
    R -->|启动或恢复| W["WorkerExecution"]
    W -->|创建会话| A["执行适配器"]
    C["部署配置"] -->|选择实现| A
    A -->|调用| T["执行工具"]
    W -->|结果与停止证据| R
```

## 从一条 Issue 到一次执行

1. **装配。** 命令行加载服务清单或单仓工作流。`Service.load` 创建各平台实例，`make_runtime` 把平台、执行器、容量和 SQLite Journal 交给 Runtime。两处入口分别见 [cli.py](../symphony/cli.py) 和 [settings.py](../symphony/settings.py)。
2. **观察。** 平台监听变化并读取原生对象。对于版本化 Issue，适配器根据正文、标签历史、评论作者及时间建立任务约定和决定。平台把观察转换为带来源的事件；Runtime 校验作用域，Journal 将事件及监听游标持久化。[平台契约](../symphony/platform.py) · [仓库适配器](../symphony/tracker/repository.py) · [决定解析](../symphony/tracker/decisions.py)
3. **迁移与派工。** Journal 取出下一条事件和任务快照，调用 `advance(before, event, policy)`。满足就绪条件后，调度器可申请领取任务；消费领取事件时仍检查容量，迁移检查任务版本和当前阶段。一次有效迁移把任务版本推进一位。[生命周期](../symphony/lifecycle.py) · [调度](../symphony/runtime.py) · [事务](../symphony/journal.py)
4. **执行。** 状态变更与对应回调在同一事务中保存。事务提交后，Runtime 分发操作，执行器为该轮任务准备工作区、连接 agent 会话。适配器将工具输出翻译为宿主请求，执行器复核授权和来源状态。执行进度和结果以事件返回。[执行器](../symphony/execution.py) · [会话协议](../symphony/execution_adapter.py)
5. **交付。** 对启用版本化验收的任务，交付清单引用具体产物。验收决定须来自约定的验收人并指向当前清单。符合自动关闭条件时，平台回调再核实原生事实并处理关闭。[决定应用](../symphony/lifecycle.py) · [关闭条件](../symphony/platform.py)

## 状态和责任归属

| 要回答的问题 | 事实或规则所在位置 |
|---|---|
| 哪个平台、哪类对象、哪次执行？ | [domain.py](../symphony/domain.py) 的 `SourceRef`、`TaskRef` 和 `Attempt`。工作任务、审查、父计划、计划成员共享事件模型。 |
| 为什么在等待？ | [lifecycle.py](../symphony/lifecycle.py) 根据约定、限制、待答问题、执行和交付证据计算阶段。查看阶段时一并查看这些字段。 |
| 平台上实际发生了什么？ | [tracker/](../symphony/tracker/) 读取原生对象和操作凭证。任务快照、消费顺序及待执行动作由 [journal.py](../symphony/journal.py) 保存。 |

任务的 `Phase` 由事件更新后的事实计算。待启动、可领取和执行中分别对应 `PENDING`、`READY`、`RUNNING`。等待负责人、外部条件或验收分别对应 `WAITING_INPUT`、`WAITING_CONDITION`、`AWAITING_ACCEPTANCE`。收尾使用 `FINALIZING`，完成、失败和取消分别使用 `COMPLETED`、`FAILED`、`CANCELLED`。这些阶段没有固定的遍历顺序。排查任务为何没有再次派工时，还要查看当前执行的停止凭证。[阶段定义](../symphony/domain.py) · [事件处理](../symphony/lifecycle.py)

## GitLab 调度、审查与收尾

[调度命令](../symphony/coordination.py) 从已登记的工作流与 Journal 读取状态，向原生 Issue 写入获得授权的决定并回读。预览指纹用于识别过期输入。授权和验收仍依据 [ADR-003](../ADRs.md#adr-003) 绑定原生身份、约定与交付版本。换调度会话时可从 Issue、MR 与任务快照继续，无须读取执行会话。

服务按 GitLab 站点和项目路径解析交付仓库，依赖与交付观察使用完整来源身份。每个项目自行读取 MR、固定提交的检查和审查证据。任务迁移只消费已核实的事实。原生评论标记用于防止重复自动审查。返工后，旧版意见、开发者回复和新版验收各自保留来源。即使发布者和负责人使用同一账号，发布清单也不会触发验收。平台批准与普通评论不跳过自动审查。只有提交、检查和验收都符合当前约定才进入收尾。

接管现有项目时，未授权工单的旧标签不会触发候选评论。对同一次指派和相同的 MR 版本，切换审查策略保留等待补证的问题及已有审查状态。重新指派或修改受审版本后，按新策略判断。交付验收仍逐项核对审查版本和凭证。

工作区管理器由部署选择。执行器复用现有租约保存领取回执，只有确认上一轮停止才允许续办。收尾回调在写入前复核原生决定，归还前复核关闭版本、归档和当前归属。外部管理器负责检出选择、进程与未保存改动检查、归还。收尾失败在既有 Journal 中留下限制。迟到的成功回执可按相同归档内容核实。

## 失败与恢复

`Journal.reduce_one` 在同一事务中消费输入、写入快照和历史、记录待执行动作。事务完成后进程退出，未完成的动作仍可从队列找回。远端请求可能已经生效而本地尚未收到响应，遇到这种情况，`Runtime.dispatch` 调用对应处理器的 `readback`，结合当前任务判断确认、延后、跳过或执行。SQLite 的原子性覆盖本地写入，远端重复执行风险需要每类动作的回读逻辑处理。[Journal](../symphony/journal.py) · [Runtime](../symphony/runtime.py)

## 扩展入口

新增平台从 `TaskPlatform` 入手；新增业务迁移从 `TaskEvent` 和 `advance` 入手；新增外部动作需定义触发条件、执行和结果回读。负责人可用明确命令暂停和恢复。
