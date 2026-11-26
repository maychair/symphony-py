# Symphony 的任务模型、状态机与平台接口

设计基线为 `maychair/symphony-py` 的 `7ab0086`。同一种任务在本地、GitLab 和 GitHub 上遵循相同的业务规则。接入新平台时实现平台接口，增加任务类型时定义它的启动条件、交付证据和回调。

当前 fork 只有 GitLab Issue 轮询。`Issue` 强制包含 `iid`，命令行直接构造 `GitLabClient`，调度器按标签派工，worker 正常退出后还会安排续跑。这几个位置是后续开发的入口。[现有模型](../../../symphony/models.py) · [命令行](../../../symphony/cli.py) · [调度器](../../../symphony/orchestrator.py)

## 1. 先定义任务

**任务是一项目标明确、能单独判断是否完成的工作。** Issue 可以承载开发任务，MR 或 PR 可以承载 Review 任务，本地任务可以要求交付一份报告。执行在哪个工作区、使用哪个模型，由执行配置决定。

| 对象 | 必要信息 | 用途 |
| --- | --- | --- |
| `SourceRef` 来源 | 平台、实例、项目的稳定 ID、原生对象类型、原生对象键 | 精确读回对象。GitLab 可用项目 ID 和 IID，GitHub 可用仓库 ID 和编号，本地可用任务库 UUID 和对象 UUID。标题、URL 和目录名仅用于展示。 |
| `Task` 任务 | `key = (source_ref, task_kind)`、目标、输入与验收约定的版本、依赖引用、业务状态、任务版本 | `development` 和 `review` 是首批任务类型。改派负责人、换 head 或重启服务，都能定位到原任务。 |
| `Observation` 来源事实 | 标题、正文、对象开闭、指派、决策及其操作者、时间和版本、交付物与评论引用 | 适配器从原生来源读回，工作流据此判断能否开工、恢复或验收。MR 的输入还包括 head、base 和目标分支。 |
| `Attempt` 一次执行 | 任务键、轮次 ID、固定输入、执行所有者、工作区归属、会话 ID、结果和停止凭证 | 一个任务可保留多轮历史。同一任务同时至多有一位有效执行所有者。一次执行结束后，业务状态仍可处于待验收。 |

例如，开发任务交付一个 PR 时，开发任务仍以原 Issue 为来源，Review 任务以该 PR 为来源。前者通过交付物引用后者，两者各自保留状态和证据。本地任务也能以某个 Git 仓库为工作对象，任务来源与代码位置可分别配置。

## 2. 再定义状态机

核心接口是纯函数 `advance(task, event, workflow) -> (next_task, effects)`。同一任务版本、同一事件和同一工作流版本产生同一决定。回调在状态决定落盘后执行，其结果以带任务键、轮次和凭证的事件返回。例如，本地用户批准开工、GitLab 或 GitHub 用户加就绪标签，经来源回读与工作流核验，都生成同一种 `Authorized(task_key, evidence_ref)` 事件。

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> ready: 开工条件满足
    ready --> pending: 开工前资格撤回
    ready --> running: 独占领取
    running --> waiting_input: 需要人补证据
    waiting_input --> running: 恢复原会话
    waiting_input --> ready: 获准另起一轮
    running --> awaiting_acceptance: 已交付清单
    awaiting_acceptance --> ready: 已授权返工
    awaiting_acceptance --> finalizing: 验收通过或有效取消
    pending --> finalizing: 有效取消
    ready --> finalizing: 有效取消
    waiting_input --> finalizing: 有效取消
    running --> finalizing: 提交结果或请求停止
    running --> failed: 本轮失败且已停止
    finalizing --> completed: 完成凭证齐全
    finalizing --> failed: 已停止并记录错误
    finalizing --> cancelled: 已停止并确认取消
    failed --> ready: 工作流允许重试
    completed --> ready: Review 符合原有重新准入条件
```

| 当前状态 | 事件与判据 | 下一状态及回调 |
| --- | --- | --- |
| `pending` 待授权 | 原生回读确认负责人、授权和依赖符合当前工作流。Review 还要核对指派和已有结果 | `ready`，进入调度队列 |
| `ready` 可执行 | 临开工重读仍合格，有容量且成功取得执行所有权 | `running`，记录轮次并调用 `start_attempt`。容量不足继续排队，开工前失去资格回到 `pending` |
| `running` 执行中 | 确实缺少需要人补充的信息，有明确的请求、接收人和恢复条件 | `waiting_input`，按工作流通知一次并记录通知凭证 |
| `waiting_input` 等待回复 | 新评论或本地答复满足该请求，操作者和适用版本符合约定 | 可恢复原会话时回到 `running`。需要另起一轮时，确认上一轮停止并符合原重触发条件后回到 `ready` |
| `running` 执行中 | 开发任务交付了可回读、与当前约定相符的清单，且工作流要求单独验收 | `awaiting_acceptance`，保存精确清单引用，确认执行停止 |
| `awaiting_acceptance` 待验收 | 有权验收的人接受该版清单，或按约定提出返工 | 接受后进入 `finalizing`。返工记录原因和输入版本，满足执行条件后回到 `ready` |
| `running` 执行中 | Review 返回已发布评论的正文、标记和原生链接，或任务满足其他既定的完成条件 | `finalizing`，调用 `verify_result`。Review 在对应 MR/PR 回读最终评论 |
| `running` 执行中 | 确认本轮发生执行错误，例如领取干净 worktree 失败 | 执行记录写明失败原因。没有活动执行时任务进入 `failed`，否则先进入 `finalizing` 确认停止。工作流允许重试且重新读回仍合格时返回 `ready` |
| `pending`、`ready`、`running`、`waiting_input`、`awaiting_acceptance` | 有效的取消决定 | 转入 `finalizing`，记录目标为 `cancelled`，请求停止该任务拥有的执行 |
| `finalizing` 收尾中 | 回读得到目标结论所需的凭证，确认执行已停，已完成适用的资源归还 | 进入目标状态 `completed`、`cancelled` 或 `failed`。停止或外部写入结果未知时保留所有权，继续核对 |
| `failed` 已失败 | 收到工作流允许的重试，上一轮已停，来源回读仍满足开工条件 | `ready`，保留失败记录，下一轮单独编号 |
| `completed` 已完成的 Review | 原生回读发现标记消失，项目既有调度条件也允许重新开工 | 同一任务回到 `ready`，原轮次和发布凭证保留 |

准备工作区、启动会话、运行一轮 Codex、等待停止确认，都属于 `Attempt` 的阶段。worker 退出只更新这次执行。开发任务的业务完成取决于交付和验收，自动 Review 的业务完成取决于已核验的 Review 结果。

### 需保留的生产行为

- **开发与验收。** 工作流可按 Issue 正文、负责人和 `symphony:ready` 生成任务约定及候选评论。验收时核对实际操作者与对应版本的交付清单。`symphony:accept` 触发约定的收尾，自动关闭遵循项目配置。当前 Issue 已关闭、其执行已停且工作区归属吻合，即可归还它的工作区，关联 Issue 可以继续打开。人工关闭也触发资源核对，业务验收按其证据单独记录。
- **自动 Review。** 对一个 MR/PR，入队及提交前都检查其原生评论里的稳定标记 `<!-- symphony-review: … -->`。摘要沿用既有 WorkRef 的 `provider`、`host`、`repository_id`、`kind`、`number`，保持原字段类型，将排序、紧凑编码的 UTF-8 JSON 取 SHA-256。任意账号发表的匹配评论都能抑制再次调度。标记被编辑或删除后按原有条件评估。工作流负责发布，已有原生评论链接时只回读标记、正文和链接。观察到标记只作为当次判断的事实。
- **等待人和本机故障。** 真正缺项目证据时，等待通知绑定任务、轮次和缺失项，合格回复才能推进。领不到干净 worktree 时，本地日志包含仓库、任务或 MR、轮次和原因，该路径的远端评论数为零。重放沿用原错误分类。

## 3. 平台只实现同一份契约

以下是后续实现的接口草图。每个 `TaskPlatform` 实例绑定一个来源范围和身份。启动入口从配置建立注册表，调度器接收统一的任务事件。

```python
class TaskPlatform(Protocol):
    async def discover(self, cursor: Cursor | None) -> Page[ChangeHint]: ...
    async def read(self, ref: SourceRef) -> Observation: ...
    async def apply(self, ref: SourceRef, action: PlatformAction,
                    operation_id: str) -> Receipt: ...
    async def readback(self, ref: SourceRef, expected: ExpectedEffect) -> Readback: ...
```

- `discover` 支持分页和续读。webhook、手工刷新、本地变更通知和轮询都可以提交 `ChangeHint`。接收端先校验目标范围和投递身份，再按引用回读。已知活动任务也按引用核对，可以补回漏掉的事件。
- `read` 返回规范化事实，包含作出决定所需的评论、决策历史或原生证据引用。分别报告暂时不可读、权限不足和确认对象消失。读取失败时保留已知状态。
- `apply` 承接发表评论、发布结果或关闭当前对象等操作。`readback` 区分已匹配、确定未生效、仍未知，凭证包含原生对象、评论或状态版本。工作流启用前核对该平台声明的能力，例如 Issue 评论、独立 Review、关闭对象。
- 运行环境通过 `start_attempt`、`resume_attempt`、`stop_attempt` 和 `release_workspace` 接收回调。平台负责原生读写，执行器负责 Codex 和工作区，任务工作流负责解释证据。三者通过状态机交换事件。

| 平台实现 | 发现和定向读取 | 原生操作及凭证 |
| --- | --- | --- |
| 本地 | 建议使用独立的 SQLite 任务库。CLI 或本地界面创建对象并记录操作者，按递增的变更序号补读，按 UUID 取任务、评论和交付物引用。 | 就绪、回复、验收、关闭、Review 结果均有可读记录。写入与操作 ID 在一个事务内提交，凭证带本地对象 ID 和版本。 |
| GitLab | 延续 Issue 轮询，增加 Issue、Note、MR 投递。按实例、项目 ID、IID 和对象类型读回 Issue 或 MR、指派、标签事件及讨论。 | 通过绑定仓库身份的受保护 `glab` 执行，身份核验失败即停止该操作。Issue 关闭和 MR 评论分别回读，结果绑定原生对象或 note 链接。[GitLab 事件](https://docs.gitlab.com/user/project/integrations/webhook_events/) |
| GitHub | 将 Issue、PR、评论和 Review 事件转换为提示，通过仓库 ID 和编号读回。区分普通 Issue 评论与 PR 评论，保留原生 reviewer 请求和 PR 版本。 | 通过配置的 GitHub 身份执行。关闭 Issue 回读其状态，Review 回读支持的评论或 Review 链接。[GitHub 事件](https://docs.github.com/en/webhooks/webhook-events-and-payloads) |

本 fork 已有的 GitLab Issue 读取迁入 GitLab 实现。现有 Elixir 服务还包含 Linear、Jira、Asana 和内存 tracker。迁移这些已有能力时沿用同一接口，分别映射各自的任务 ID、状态、评论和可执行操作。内存实现可供临时使用，本地持久任务使用上表的本地实现。

## 4. 重复投递、并发和重启

建议用 SQLite 持久化任务状态、执行所有者、已消费事件、待执行回调及其凭证。本地任务库提供面向用户的来源事实，调度日志保存 Symphony 的决定，两者职责独立。

1. 收到提示后原生回读。按平台、来源范围和投递 ID 识别重复投递。同一变化也可能被轮询发现，业务去重还要核对任务、适用输入与证据。游标在相应提示持久化后推进。
2. 在一个事务内校验任务版本、应用状态转移并登记待执行回调。每项操作有唯一持久化的 `operation_id`，同一意图的重试沿用该 ID。任务键上的所有权约束防止两个 worker 同时开工。回调带轮次与所有者，旧 worker 的迟到结果不能覆盖新一轮。
3. 回调成功后保存原生凭证。发布超时或进程在响应前退出时，先按稳定标记或原生凭证回读，结果未知就保留待核对记录。重复 webhook 和重启均走同一路径。已确认的历史凭证用于审计，后续调度仍检查当前来源事实。
4. 重启时恢复待执行回调，核对原会话、工作区归属和停止凭证，再决定接续、重试或收尾。迁入现网时需要识别现有 Issue 执行记录和 Review 日志，按仓库交接唯一执行所有者。

## 5. 后续开发的交付边界

先把现有 GitLab 轮询接到 `TaskPlatform`，让本地对象和 GitLab Issue 走通同一个 `pending → ready → running` 入口。保留 `tracker.kind: gitlab`、原有工作流模板的 `issue` 变量及状态查询入口。随后接入 GitHub、原生回读、Review 和验收收尾。业务状态和执行阶段在状态接口中分别呈现。

| 核对场景 | 应观察到的结果 |
| --- | --- |
| 本地任务、GitLab Issue、GitHub Issue 获得等价授权，同一提示重复到达 | 相同的状态转移，每个任务只有一个有效执行 |
| 同一 GitLab 项目中 Issue 和 MR 同号，或不同 GitHub 仓库的 Issue 同号 | 分别定位和持有工作区，评论与关闭指向正确对象 |
| MR/PR 已有匹配标记，或发布后响应丢失再重启 | 原生回读已有评论，重复投递不增发。编辑或删除标记后按现有资格重新判断 |
| 本机无可用 worktree，或任务真正缺少对方提供的证据 | 前者留下本地失败记录，后者进入等待并产生一次适用通知 |
| 当前 Issue 验收并关闭，另一关联 Issue 仍打开 | 只归还当前任务拥有且确认停用的工作区，保留另一任务的执行 |
