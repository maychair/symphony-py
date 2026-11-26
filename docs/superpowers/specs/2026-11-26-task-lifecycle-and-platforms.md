# Symphony 的任务模型、状态机与平台接口

设计基线为 `maychair/symphony-py` 的 `7ab0086`。Symphony 定义任务、维护状态机并注册任务管理平台。GitLab、本地文件和 GitHub 分别继承同一个 `TaskPlatform` 基类。每个平台自己监听来源变化，向 Symphony 提交任务事件，并为任务状态提供回调。增加任务类型时定义业务规则，接入新平台时实现基类并注册实例。

当前 fork 只有 GitLab Issue 轮询。`Issue` 强制包含 `iid`，命令行直接构造 `GitLabClient`，调度器按标签派工，worker 正常退出后还会安排续跑。这几个位置是后续开发的入口。[现有模型](../../../symphony/models.py) · [命令行](../../../symphony/cli.py) · [调度器](../../../symphony/orchestrator.py)

### 生产兼容基线（2026-11-26）

北京时间 10:22 核对时，`maychair/symphony` 远端 `main` 为 `842caa8`。生产 `/api/v1/state` 返回的 `source_sha256` 为 `f2c163dc4fc851948f10b6f8f89f0862a3e1812d37c9a4fda9d2fa826137d1e4`，与其直接后继提交 `64208c8` 的构建输入一致。该提交修复了移除就绪标签后的恢复。以下迁移验收包含这项修复，平台基类、本地文件平台和 SQLite 调度日志是 Python 设计目标。

| 当时生效的配置 | 迁移时要保持的行为 |
| --- | --- |
| 5 个 GitLab 仓库启用版本化 Issue 工作流、原生 Goal、事件驱动的自动 Review 和关闭 Issue 收尾，另 1 个仅启用 Review | 开发和 Review 独立开关。6 个 Review 监听器均为 `listening / webhook`，其中 2 个仓库还配置了 MR 合并收尾，1 个仓库配置了签名委托授权 |
| 1 个 GitHub 仓库运行 Issue 轮询与原生 Goal，Review 已关闭 | 兼容原生 Issue 路径。版本化验收和 GitHub Review 分别按仓库能力启用 |
| 7 个仓库均使用 Codex，服务清单未配置 `plan_roots` | 跨仓父计划和成员验证已有源码实现，列入独立验收。OMP、SSH 和其他 tracker 保留各自的适用范围 |

服务清单按仓库装配工作流、身份和监听器，运行接口给出实际构建及监听状态。模型、仓库名单和私有凭据由部署配置提供。[多仓服务契约](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/README.md#multiple-repositories-in-one-service) · [构建标识](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/lib/symphony_elixir/build_info.ex) · [远端主线基准](https://github.com/maychair/symphony/commit/842caa8f838bce3e164536b5bad36107bd6a4564)

## 1. 先定义任务

**任务是一项目标明确、能单独判断是否完成的工作。** Issue 可以承载开发任务，MR 或 PR 可以承载 Review 任务，本地任务可以要求交付一份报告。执行在哪个工作区、使用哪个模型，由执行配置决定。

| 对象 | 必要信息 | 用途 |
| --- | --- | --- |
| `SourceRef` 来源 | 注册的平台实例 ID、来源范围的稳定 ID、原生对象类型、原生对象键 | 精确读回对象并找到负责回调的实例。GitLab 用项目 ID 和 IID，GitHub 用仓库 ID 和编号，本地用已注册的任务目录 ID 和文件内稳定的任务 ID。路径仅用于定位文件，改名沿用原任务。 |
| `Task` 任务 | `key = (source_ref, task_kind)`、目标、约定版本、依赖、业务阶段、结论、限制集合、任务版本 | 区分普通 Issue 工作、独立 Review、父计划和计划成员。普通工作的研究、开发、混合类型属于验收约定。负责人、任务类型标签或 head 的变化都能追溯到原任务。 |
| `Observation` 来源事实 | 正文版本、原生开闭、指派、带操作者与版本时间的标签和评论、交付物引用 | 工作流据此判断能否开工、恢复或验收。Review 另固定 base、head、目标分支和工作流指令摘要，签名代发的评论分别保留原生发布者和获授权人。 |
| `TaskEvent` 任务事件 | 来源引用、事件 ID、来源版本与证据引用、事件种类和内容，来源可验证时附操作者与发生顺序 | 平台把标签增删、评论回复或文件编辑翻译成任务能理解的事实。例如回复事件包含所答问题和答复版本，是否可以恢复由状态机判断。 |
| `Attempt` 一次执行 | 轮次、角色及代次、固定输入、执行所有者、工作区、后端与主机、thread/turn、预算消耗和停止凭证 | 一个任务可保留多轮历史，同时至多一位有效执行所有者。开发者和独立验证者分代执行。停止事实与业务结论分开记录。 |
| 交付与限制 | 各验收项对应的 MR 版本或报告摘要、检查凭证、清单版本，以及限制的原因、作用范围、来源和解除记录 | 暂停、问题、依赖、预算与授权撤回都能独立存在。一次回复只改变它所回答的事项。业务结论、原生关闭、原生停止、资源归还分别可查。 |

例如，开发任务交付一个 PR 时，开发任务仍以原 Issue 为来源，Review 任务以该 PR 为来源。前者通过交付物引用后者，两者各自保留状态和证据。本地任务也能以某个 Git 仓库为工作对象，任务来源与代码位置可分别配置。

## 2. 再定义状态机

核心接口是纯函数 `advance(task, event, workflow) -> Transition | None`。工作流依据事件证据、约定和已有任务状态判断是否转移。`Transition` 记录变更前后的任务、变化字段和触发事件。阶段、阻塞项、交付证据和执行所有权都属于任务状态。没有有效变化时返回 `None`，只确认事件已消费。

Symphony 用转换后的任务阶段查找所属平台注册的回调，再用前后状态的差异匹配其触发条件。匹配到的回调和新任务版本在同一事务登记，提交后才执行。结果携带操作 ID 和凭证，作为新事件返回。比如答复解除了一个问题，但任务仍有人工暂停，状态机只更新阻塞项。只有取得执行权并进入或获准恢复 `running`，才触发对应的执行动作。

```mermaid
sequenceDiagram
    participant P as 任务所属平台
    participant S as Symphony
    participant J as 调度日志
    P->>S: 监听来源、回读事实并提交 TaskEvent
    S->>S: 状态机计算 Transition
    alt 任务状态发生变化
        S->>J: 原子确认事件已消费、保存状态和待执行回调
        J-->>S: 提交成功
        opt 本次转换需要平台动作
            S->>P: 调用该状态下匹配本次变化的回调
            P-->>S: 返回执行凭证，作为新事件处理
        end
    else 任务状态相同
        S->>J: 仅记录事件已消费
    end
```

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> ready: 开工条件满足
    ready --> pending: 开工前资格撤回
    ready --> running: 独占领取
    running --> waiting_input: 需要人的决定或证据
    waiting_input --> running: 恢复原会话
    waiting_input --> ready: 获准另起一轮
    running --> waiting_condition: 等待依赖或中途交付
    waiting_condition --> ready: 约定的继续条件已满足
    waiting_condition --> awaiting_acceptance: 最终清单的交付证据齐全
    waiting_condition --> finalizing: 有效取消或合并验收成立
    running --> awaiting_acceptance: 清单与交付证据齐全
    awaiting_acceptance --> ready: 已授权返工
    awaiting_acceptance --> finalizing: 验收通过或有效取消
    pending --> finalizing: 有效取消
    ready --> finalizing: 有效取消
    waiting_input --> finalizing: 有效取消
    running --> finalizing: 提交终局结果或办理取消
    running --> failed: 本轮失败且已停止
    finalizing --> completed: 完成凭证齐全
    finalizing --> failed: 已停止并记录错误
    finalizing --> cancelled: 已停止并确认取消
    failed --> ready: 工作流允许重试
    completed --> ready: Review 符合原有重新准入条件
    completed --> waiting_input: 版本化 Issue 在平台被重开
    cancelled --> waiting_input: 版本化 Issue 在平台被重开
```

| 当前状态 | 事件与判据 | 下一状态及回调 |
| --- | --- | --- |
| `pending` 待授权 | 原生回读确认负责人、授权和依赖符合当前工作流。Review 还要核对指派和已有结果 | `ready`，进入调度队列 |
| `ready` 可执行 | 临开工重读仍合格，有容量且成功取得执行所有权 | `running`，记录轮次并调用 `start_attempt`。容量不足继续排队，开工前失去资格回到 `pending` |
| `running` 执行中 | 收到人的暂停决定、授权被撤回，或有明确的问题需要人答复 | `waiting_input`，保存限制及恢复条件。需要人采取行动时，按工作流通知一次并记录凭证 |
| `waiting_input` 等待人处理 | 有权答复的人解决当前问题，或授权人有效解除相应限制 | 只解除对应限制。其余限制也已解除且原生会话可续时回到 `running`。需另起一轮时，确认上一轮停止并符合原重触发条件后回到 `ready` |
| `running` / `waiting_condition` | 依赖、技术审查或中间交付阻止下一步 | 记录依赖所需阶段或 `continue_after: merged` 和固定 MR 版本。相应原生事实成立才重新准入。最终清单提交后停止执行，等待必需的交付证据，再进入单独验收或按既有合并约定收尾 |
| `running` 执行中 | 研究、开发或混合任务提交了可回读的最终清单，交付证据齐全且需要单独验收 | `awaiting_acceptance`，保存精确清单引用，确认执行停止 |
| `awaiting_acceptance` 待验收 | 有权验收的人接受该版清单，或按约定提出返工 | 接受后进入 `finalizing`。返工记录原因和输入版本，满足执行条件后回到 `ready` |
| `running` 执行中 | Review 提交结果及当前发布模式要求的凭证，或任务满足其他既定的完成条件 | `finalizing`，调用 `verify_result`。启用发布的 Review 在对应 MR/PR 核对最终评论的正文、标记和链接，本地模式核对已持久化的提交结果 |
| `running` 执行中 | 确认本轮发生执行错误，例如领取干净 worktree 失败 | 执行记录写明失败原因。没有活动执行时任务进入 `failed`，否则先进入 `finalizing` 确认停止。工作流允许重试且重新读回仍合格时返回 `ready` |
| 尚在处理的任务 | 有效的取消决定 | 转入 `finalizing`，记录目标为 `cancelled`，请求停止该任务拥有的执行 |
| `finalizing` 收尾中 | 取得工作流要求的结论与原生停止凭证。版本化 Issue 另须回读原生关闭，独立 Review 核对结果凭证 | 进入 `completed`、`cancelled` 或 `failed`。未证实停止时阻止新的执行。资源归还单独记账和重试，已成立的业务结论仍然有效 |
| `failed` 已失败 | 收到工作流允许的重试，上一轮已停，来源回读仍满足开工条件 | `ready`，保留失败记录，下一轮单独编号 |
| `completed` 已完成的 Review | 原生回读发现标记消失，项目既有调度条件也允许重新开工 | 同一任务回到 `ready`，原轮次和发布凭证保留 |
| `completed` 或 `cancelled` 的版本化 Issue | 平台将已关闭的当前 Issue 重开 | 进入 `waiting_input`，保留已有凭证，等待授权人处理 `reopen` 限制 |

准备工作区、启动会话、运行一轮 Codex、等待停止确认，都属于 `Attempt` 的阶段。worker 退出只更新这次执行。开发任务的业务完成取决于交付和验收，自动 Review 的业务完成取决于已核验的 Review 结果。

现版在 GitLab 与 Codex 原生 Goal 的组合上支持 `task_workflow`。它对外有 `ready / running / waiting / review / ended` 五个逻辑状态，兼容接口根据任务、限制和证据投影这些值。手工关闭且缺少验收证据的 Issue 留在等待核对，已停止的执行仍可触发资源归还。只有有效结论、原生关闭、原生停止三项齐全，才投影为 `ended`。GitHub 和本地实现复用决策规则，各自验证原生证据如何取得。

### 2.1 普通 Issue 的授权、恢复与交付

| 输入 | 工作流决定与回调 |
| --- | --- |
| 首次开工 | 唯一指派人与原生操作者满足约定，正文版本与唯一类型标签（`type:research`、`type:development` 或 `type:mixed`）匹配。标签授权绑定在它之前发布、可唯一确定且未经编辑的候选，也支持显式绑定该版的授权评论。缺少约定和原授权失效各有对应提示。Python 的便捷入口可从正文生成约定与候选，已有 ready 事件只授权当时能核实的版本。 |
| 人与引擎的操作 | 人控制 `symphony:ready`、`symphony:rework`、`symphony:accept`。引擎维护并回读 `symphony:running`、`symphony:review`、`symphony:blocked`、`symphony:failed`。标签事件只消费一次，授权引用为 `label:ID@ACTOR@CREATED_AT`，评论决定引用为 `note:ID@VERSION`。项目启用 Coordinator 代发时，验证 Ed25519 签名、受托发布者、授权人、来源对象、有效时间和原始请求。 |
| 暂停、回复、放行 | 支持带版本的 `pause/resume/release/restrict/budget/cancel` 决定和现有明确的自然语言暂停、恢复。决策交接后，唯一指派人在引擎问题之后的首条合格回复可解除该问题。手工暂停、其他验收项限制和预算仍各自生效。技术 Review 交接使用其约定的验收或返工动作。 |
| 移除后重新添加 ready | 已开工 Issue 撤下 `symphony:ready` 要保存 `external_routing` 及最近移除时间。即使两次读取之间已重新添加，也要检查原生标签历史。恢复时须有当前 ready、有效约定，以及授权人针对该约定提交的 `resume` 或 `release`，其中 `restrictions` 须点名 `external_routing`。决定须严格晚于最近一次移除，历史不可得时采用首次观察移除的时间。旧决定和同一时间戳均保留限制。 |
| 普通依赖 | 一项依赖可约束整个任务或指定验收项。同仓依赖 Issue 以原生关闭为准，依赖 MR 以原生合并为准。相关 Issue 关闭或重开、MR 状态变化时，定向唤醒原任务重读。其他独立验收项可在已有授权内继续。 |
| 中途交付与最终验收 | 已验证的中间 MR 可申请 `continue_after: merged`，仅该固定版本的原生合并才释放对应等待，再作准入。最终清单按验收项列齐交付物。研究交报告，开发交 MR，混合任务两者都交。报告绑定所属 Issue 的原生评论与正文摘要，MR 绑定源版本、检查、技术 Review 和实际合并。单独验收由指定验收人绑定这版清单，仅完整覆盖任务的单个开发 MR 可按约定以合并验收。 |
| 关闭与返工 | 返工绑定既有验收项及剩余预算，新增范围需新的授权。自动关闭依 `close_on_conclusion` 和原生回读。当前 Issue 关闭且确认停止后，可以归还它拥有的工作区，关联 Issue 可以继续打开。外部重开当前 Issue 会产生待处理的 `reopen` 限制。最终交接写清交付物和“需要你做什么”。 |

迁移现有 `task_handoff(review/decision/blocked)` 及已验证 MR 的轮次交接记录 `review-request-ATTEMPT.json`。平台回调在所属 Issue 发布并核对通知，断点恢复沿用原意图。`stage_results` 分别给出准入、MR 发布、Review 交接、原生停止、业务验证和错误，纯研究任务的 MR 阶段显示为不适用。[任务决策与验收](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/docs/task-workflow.md) · [交接与执行恢复](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/docs/repository-issues.md) · [阶段结果](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/lib/symphony_elixir/run_journal.ex)

### 2.2 独立 Review

- **准入。** 从原生 reviewer 指派发现 MR/PR，核对当前状态、既有批准或人工审查，以及是否已有自动 Review 标记。系统指派消息单独处理。领取时固定目标、base/head、目标分支、工作流与 Playbook 内容摘要。交付前输入变化可按现有规则替换已停止的轮次。撤销指派或原生关闭时，核对资格并停止未完成执行。
- **执行与发布。** Review 使用普通 Agent 会话和隔离临时目录。工作流负责领取源码工作区、按既有 Spec 与 Standards 审查、运行可选的 `result_command`、发布并归还资源。手动审查复用同一套指令。引擎接收 `workflow_submit` 的结果和凭证。开启发布时，结果必须含最终评论，在确认原生停止后核对标记、正文和原生链接。`publish_results: false` 时保留本地结果。正式批准 MR 和执行合并各自需要授权。
- **评论去重。** 每个符合条件的 MR/PR 只需交付一轮自动 Review。入队和替换前检查该对象的原生评论，交付时回读最终评论。沿用末尾空行后的标记 `<!-- symphony-review: … -->`，保留 `provider, host, repository_id, kind, number` 的原类型，将键排序并紧凑编码为 UTF-8 JSON 后取 SHA-256。任意账号发表的匹配评论均能抑制调度，同一 MR/PR 更新 head 也沿用该标记。标记编辑或删除后，按原有调度条件判断。状态通知单独识别。
- **缺证据与执行错误。** 当前 GitLab 轮次确需补充项目证据时，按任务、轮次和缺失项发一次状态讨论，提及配置的 reviewer，说明已有结论、所需输入及重新申请条件。发送意图先落盘，重放和发送结果不明时只回读。领取干净 worktree 失败则在本地记录仓库、MR、轮次和原因，该路径在初次、重试及旧记录重放时的远端评论数均为零。[Review 协议](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/docs/review-workflow.md) · [评论识别](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/lib/symphony_elixir/review_lane/policy.ex)

### 2.3 跨仓父计划和独立验证

这是现版已有、当前生产清单未启用的工作流。父任务协调，成员任务执行，共用 `TaskPlatform`、状态机和调度容量。注册 `plan_roots` 后，先读回父 Issue、固定的计划版本、原生授权、成员清单、验收项和集成成员，校验依赖无环且集成覆盖完整。父任务本身不领取开发 worker。[父计划与成员契约](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/docs/workflow-lifecycle.md#sealed-plan)

1. 每个成员绑定仓库、授权版本、角色、代次和输入。开发者提交固定 Git 快照或报告，独立验证者使用单独的工作区核对该版本。主机执行配置的检查并保留输入、命令与结果凭证。失败可在原范围和预算内修复，下一代验证重读新的候选。若独立 Review 与计划成员同时声称负责同一候选，先核对归属，归属不明时等待处理。[成员验证](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/docs/workflow-lifecycle.md#member-lifecycle-reducer) · [Review 归属](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/lib/symphony_elixir/review_lane/ownership.ex)
2. 依赖边明确要求 `verified`、`delivered` 或 `published`。下游只消费该阶段可取回的固定产物，并记录消费者引用。合并改变提交时，验证实际交付版本及其与候选的关系。成员 Issue 的关闭时间不能替代这些证据。[依赖证据](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/docs/workflow-lifecycle.md#native-dependency-evidence)
3. 父清单汇总全部成员及集成结果，人的验收只绑定该版清单。拒绝时按原验收项定位受影响的成员与消费者，对原 Issue 核对后重开，沿用剩余预算。归属不唯一时请求澄清。原生发布和重开使用持久化意图及回读。整条路径仍需真实平台验证。现版保留已有产物和所有者凭证，自动回收产物、自动接管失联的 Review 和对非 Git 候选执行受监督命令仍待开发。[父清单与局部返工](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/docs/workflow-lifecycle.md#parent-manifest-acceptance-and-scoped-rework) · [运行与恢复边界](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/docs/workflow-lifecycle.md#live-review-cancellation)

## 3. 平台基类、监听与状态回调

`TaskPlatform` 是所有任务管理平台共用的抽象基类。一个实例负责一个已配置的来源范围。它监听外部变化、读回任务所需的事实，并提供状态回调的具体实现。Symphony 持有平台注册表、任务和状态机。状态机只处理 `TaskEvent`，转换规则可以直接用于三个平台。

```python
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass

EventSink = Callable[[Sequence[TaskEvent], Cursor | None], Awaitable[None]]


@dataclass(frozen=True)
class StateCallback:
    name: str
    matches: Callable[[Transition], bool]
    run: Callable[[CallbackInvocation], Awaitable[Receipt]]


class TaskPlatform(ABC):
    platform_id: str

    @abstractmethod
    async def listen(self, cursor: Cursor | None, emit: EventSink) -> None: ...

    @abstractmethod
    async def read(self, ref: SourceRef) -> Observation: ...

    @abstractmethod
    def state_callbacks(self) -> Mapping[TaskPhase, Sequence[StateCallback]]: ...

    @abstractmethod
    async def readback(self, call: CallbackInvocation) -> Readback: ...
```

**注册。** 启动入口按配置创建具体子类，调用 `symphony.register_platform(instance)`。例如同一服务可以同时注册以下实例。

```python
symphony.register_platform(GitLabPlatform(gitlab_project))
symphony.register_platform(LocalFilePlatform(task_directory))
symphony.register_platform(GitHubPlatform(github_repository))
```

注册时核对实例 ID、来源范围是否唯一，以及所启用工作流需要的平台回调是否齐备。启动后，每个实例从自己的游标运行 `listen`，关闭时停止监听并保留已接收的工作。入站的 `emit` 绑定该实例的来源范围，出站回调按任务的 `SourceRef` 找回同一实例。新增平台的改动集中在子类和启动注册处。

**监听。** webhook、轮询或文件通知由平台自己接收。平台定位对象，调用 `read` 取得来源版本和决策证据，再把统一事件交给 `emit`。例如就绪标签增删分别产生 `ReadinessChanged(true/false)`，针对某个问题的回复产生 `ReplyRecorded`。事件描述发生了什么，是否构成授权、能否解除限制由工作流判断。`emit(events, next_cursor)` 在本批事件和该实例的下一游标一同落盘后返回，无游标的投递传 `None`。需快速应答的 webhook 先保存原生提示，再异步读取并投递事件。已记录对象和未处理提示可按引用重新核对。暂时读取失败时保留待办与已知状态。

**回调。** 每个平台按任务阶段提供 `StateCallback` 列表。每项的 `name` 在该实例和阶段内唯一且跨重启稳定，`matches` 只检查转换的前后值，`run` 执行平台操作。比如在 `running` 注册 `sync_status`，进入该阶段时 GitLab 更新引擎标签，本地文件平台写入状态输出。在 `waiting_input` 注册 `request_input`，仅当工作流新增了需要通知的问题时调用。在同一阶段处理旧问题时，其他暂停仍生效。重复观察同一状态不登记新回调。`CallbackInvocation` 包含已提交的转换、动作目标和稳定的 `operation_id`。涉及关闭、发布等操作时，回调沿用该转换记录的业务授权。

`start_attempt`、`resume_attempt`、`stop_attempt`、`release_workspace` 由共用执行器处理。一次已提交的转换可以分别要求执行器启动一轮工作、要求所属平台同步状态，两项动作各有一个归属和回执。独立 Review 的最终评论仍由已获授权的 Agent 工作流发布，平台回读其结果。缺证据通知有独立的状态回调。`readback` 区分已匹配、确定未生效和结果未知。

| 具体子类 | 它监听什么、如何形成事件 | 它如何执行状态回调 |
| --- | --- | --- |
| `GitLabPlatform` | 按仓库接收 Issue、Note 和 MR webhook，或使用已有轮询。按原生对象及标签事件、评论版本读回，保留操作者和可证明的顺序。 | 按仓库绑定身份通过受保护的 `glab` 同步引擎标签、发布问题或按授权关闭当前 Issue，回读标签、note 或关闭凭证。[GitLab 事件](https://docs.gitlab.com/user/project/integrations/webhook_events/) |
| `LocalFilePlatform` | 监听注册目录中任务文件的创建、修改和改名。按文件内任务 ID 读回就绪声明、问题回复、验收决定或交付物版本，转换为与远端相同的事件。用户可直接编辑文件。 | 把引擎状态、待答问题或交付回执写入该任务独立的输出文件，采用原子替换并回读任务 ID、操作 ID 与版本。用户编写的任务内容保留在输入文件。 |
| `GitHubPlatform` | 监听 Issue、PR、评论、Review，或按配置轮询。按仓库 ID 与编号读回，保留 reviewer 请求、PR 版本及原生事件证据。 | 通过配置的 GitHub 身份更新相应对象、提问或按授权关闭，回读状态、评论或 Review 链接。[GitHub 事件](https://docs.github.com/en/webhooks/webhook-events-and-payloads) |

以等待答复为例，GitLab 平台读回 Issue 的新评论，本地文件平台读回针对同一问题的答复字段。两者都发出带问题 ID 和答复版本的 `ReplyRecorded`。同一份工作流检查答复人和剩余阻塞项。符合恢复条件时，所属平台收到同步状态的回调，共用执行器收到恢复动作。核心规则里只出现问题、答复和执行权。

文件系统通知只负责唤醒本地平台。相同内容连续保存、编辑器临时文件和引擎输出回写都不会产生新的用户决定。改名保留原任务 ID，重启时按目录补读。普通编辑与最近确认的内容比较，需逐次消费的决定按稳定的决定 ID 区分，允许用户合法地把内容改回旧值。涉及授权先后次序时，使用文件中可核对的决定记录。单次快照及文件修改时间只证明当前可见的版本。工作流要求验证操作者时，使用该来源配置的身份凭证。GitLab、GitHub 同样保留各自可核实的事件历史。

现版 Elixir 还注册了 Linear、Jira、Asana 和内存 tracker，后续按相同基类接入。旧规格中的 Beads 扩展未列入现版适配器注册表。本地文件是 Python 方案的持久任务来源。[现版 tracker 注册表](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/lib/symphony_elixir/tracker.ex)

### 仓库路由与事件

服务启动入口读取 `SERVICE.md` 的 `repositories` 清单，为每个仓库装配独立的 Workflow 缓存、平台身份、队列、并发额度、Review 监听器、工作区和日志目录。仓库内的 Issue、Review 和已配置的计划成员共用容量。原生范围与存储目录需能唯一归属。工作流内容更新失败时继续使用最后一次有效配置，更改仓库成员、身份环境、存储范围或事件模式通过重启生效。聚合接口用 `?repository=ID` 定位仓库，归属不唯一时返回明确错误。[多仓执行](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/README.md#multiple-repositories-in-one-service)

保留 `POST /api/v1/webhooks/gitlab`。公共 HTTP 入口将请求交给已注册范围的 GitLab 平台实例。该实例校验项目和密钥，持久化目标后应答，再把 Issue、Issue Note、MR 和 MR Note 转成相应任务事件。合并事实还能唤醒已绑定的交付或资源归还。事件模式只回读点名的对象和已记录依赖。现版 Issue/Review 读取失败按配置周期最多重试三次，保留提示供新事件或重启重放。计划成员结果及跨仓事件也能精确唤醒相应计划。空闲监听和 worker 看门狗都避免全库扫描。[事件路由与重放](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/README.md#gitlab-webhook-routing)

GitLab 身份由受保护入口按仓库绑定。人授权、引擎写状态、可选受托代发是不同权限。平台原生工具采用宿主凭据，Codex 新建与恢复会话均隔离 tracker 凭据环境，沿用配置的 sandbox、审批和工具范围。创建原生 Issue、推送交付、批准和合并分别经过项目既有入口和授权。上述限制同样适用于本地任务引用的远端仓库。[原生工具与身份边界](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/docs/repository-issues.md)

## 4. 重复投递、并发和重启

SQLite 用作调度日志，保存任务状态、执行所有者、接收与消费的事件、待执行回调及凭证。本地用户编辑的任务事实保存在已注册目录，远端任务事实由相应平台回读。

1. 平台按实例、来源对象和原生变更标识去重。webhook、轮询或重启可能发现同一次变化，状态机还要核对任务当前版本和证据。相应提示或事件持久化后才推进监听游标。
2. 在一个事务内校验任务版本、标记事件已消费，并为有效转换保存新状态和待执行回调。版本竞争时基于最新状态重算。每个逻辑动作以任务键、转换版本、处理者、动作和目标确定唯一的 `operation_id`。回调的重试沿用原 ID，迟到的旧轮回执只核对原操作。
3. 调度器只派发已提交的回调。执行前核对动作是否仍适用及执行所有权。发布结果不明时，先用原操作 ID、稳定标记或原生引用回读。已匹配则补记凭证，仍未知则保留待核对。平台将自己写入的状态标签或输出文件识别为回执，同一批通知中人的修改照常处理。引擎标签漂移时按已提交状态修复显示，独立 Review 标记的变动继续按第 2.2 节判定。
4. 重启时恢复各实例的监听和待执行回调，核对原会话、工作区归属和停止凭证，再决定接续、重试或收尾。待办仍绑定原平台实例。迁入现网时识别现有 Issue 执行记录和 Review 日志，按仓库交接唯一执行所有者。

### 执行、预算与资源回调

| 回调 | 输入、结果与恢复条件 |
| --- | --- |
| 启动、续接、停止原生 Goal | 创建 thread/turn 前记录分配意图，持久化 attempt、主机、后端、原生 ID 与工作区所有者。续接须回读原 thread 空闲且归属吻合。撤权、超时或取消时阻止新 turn，协作停止 Goal、中断活动 turn 并回读原生停止。分配未知、所有者不明或无法证明停止时保留 Incident，等待核对。传统 turn 模式和本地 OMP RPC 保留后端自身的会话与停止证据，SSH worker 另绑定执行主机。 |
| 计算预算与重试 | 按任务累计运行时间、自动等待和返工退避。人工暂停、待决定和等待验收在原生停止确认后停表，重启与换轮都沿用已用额度。预算追加绑定授权决定，deadline 单独推进。版本化普通 Issue 的已停止瞬态失败可自动返工一次，后续失败进入持久 Incident，等待新的有效决定。webhook 读取重试使用独立计数。 |
| 选择模型与指令 | 按工作角色选择并保存有效模型、推理档位、指令摘要及后端，开发与 Review 可独立配置。迁移目标沿用既定的工作模型 `gpt-6.2-sol / medium` 和 Review 模型 `gpt-6.2-astra`。本次核对时，6 个 Review 配置显式指定 Astra，开发 Workflow 通过 `codex app-server` 继承配置，服务账户的 Codex 配置文件默认档位为 `high`。切换时应从实际会话核对生效值。 |
| 按 Issue 或 MR 归还资源 | `workspace.issue_cleanup_command` 用原生 Issue 关闭时间标识一次收尾，确认执行停止、校验当前所有者后归还。失败保留待重试。独立的 `workspace.merge_cleanup_command` 接收已认证的项目和 MR 提示，回读合并与任务关联，一次只运行一个清理流程，后到提示入队。手工合并或仓库只开 Review 时也可按配置触发。保留检出内容及其他任务所有权。 |

切换时读取原有 `run.json`、执行锁归属、待办交接、Review v4 日志及其所有者凭证。新服务从已记录意图和原生事实恢复，不给旧记录补写推测的授权、验收或停止凭证。旧 Review 日志的更早格式仅作审计。保留现有项目的交付命令和 worktree 所有者协议。[执行与计费](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/docs/task-workflow.md#accounting-recovery-and-rollout) · [后端选择](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/lib/symphony_elixir/execution_backend.ex) · [两类资源归还](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/README.md#merged-delivery-cleanup)

## 5. 看板、运行接口与上线核验

- **看板 `/`。** 按来源事实和执行记录投影 Todo、In Progress、Human Review、Done。Issue 看板成员资格由人工 `symphony:todo` 及配置的唯一指派人决定，执行准入另查 ready。普通版本化 Issue 的 Done 要重读有效约定、清单和验收，结合原生关闭和停止。证据缺失或已编辑的已关闭 Issue 显示 Human Review 和待办动作。自动 Review 卡片独立列出固定版本、轮次、结论、结果链接和历史。手工 Review 保留在原生平台。[只读看板](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/docs/taskboard.md) · [自动 Review 卡片](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/lib/symphony_elixir/taskboard/reviews.ex)
- **对外接口。** 兼容 `/runtime`、`GET /api/v1/state`、`GET /api/v1/runs/:issue_identifier`、`GET /api/v1/taskboard` 及其项目和 Issue 详情，以及按仓库的 `POST /api/v1/refresh`。看板读取只做投影，读错误按项目展示。已退出使用的看板创建、评论、状态操作 POST 保留现有鉴权与 `410 taskboard_read_only` 语义。人的操作链接到所属来源，本地任务由本地入口办理。[现有路由](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/lib/symphony_elixir_web/router.ex)
- **运行证据。** 状态接口提供运行、阻塞、重试、监听健康与未处理提示、执行后端、预算和 token 用量、构建与能力版本。日志关联仓库、任务、attempt、thread/turn。累计用量与单次增量分别处理，重放不重复计数。保留会话证据导出中工具响应、实际退出码和未知结果的区别。[用量口径](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/docs/token_accounting.md) · [会话证据](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/scripts/session_evidence.py)
- **上线。** 保留只读 `--preflight [--issue ID]`、已安装可执行文件和源码摘要。现版能力清单为 v2，包含 `task_workflow` v2、`review_lane` 与 `review_workflow` v4、`plan_contract` v1/v2。预检验证配置、来源读取和提示词渲染，每个仓库按所需协议另验原生读写与恢复。先用独立日志副本比对准入决定。交接时，旧服务先停止领取，核清在途执行和未确认写入后，再由新服务取得该仓库的唯一执行权。回退也从最新凭证核对，防止双重执行或重发评论。[预检](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/lib/symphony_elixir/preflight.ex) · [能力版本](https://github.com/maychair/symphony/blob/842caa8f838bce3e164536b5bad36107bd6a4564/elixir/lib/symphony_elixir/workflow_capability.ex)

## 6. 后续开发的交付边界

先把现有 GitLab 轮询封装进 `GitLabPlatform.listen`，与 `LocalFilePlatform` 一起注册。两者经同一状态机走通 `pending → ready → running`，再注册 `GitHubPlatform`。保留 `tracker.kind: gitlab`、原模板的 `issue` 变量和状态查询入口。迁移生产时先验 Review 单通道，再验版本化 Issue 从授权到收尾、GitHub Issue 轮询和多仓共存。跨仓父计划、其他 tracker 和可选后端分别声明能力，通过相应场景后启用。

| 核对场景 | 应观察到的结果 |
| --- | --- |
| 本地任务、GitLab Issue、GitHub Issue 获得等价授权，同一提示重复到达 | 相同的状态转移，每个任务只有一个有效执行 |
| 已注册的 GitLab 和本地任务分别通过 Issue 评论、任务文件回复同一个待答问题 | 相同的 `ReplyRecorded` 语义和状态转换。回调各自送回来源实例，只有满足恢复条件的任务才触发一次恢复动作 |
| 编辑器以改名方式保存文件、重复保存相同内容，随后收到平台自身的输出写入通知 | 原任务 ID 保持稳定，只有有效输入变化可产生转换。重复通知及回写都不会新增业务回调 |
| 状态事务提交前中断，或已提交但回调回执丢失后重启 | 前者可重放事件，只有提交后才能发出回调。后者按原操作 ID 找到所属平台，回读已有动作并记录结果 |
| 再注册一个来源范围不同的同类平台，或一个实现同一基类的新平台 | 各实例独立监听，回调只路由到任务所属实例，任务定义和状态机规则可以原样使用 |
| 同一 GitLab 项目中 Issue 和 MR 同号，或不同 GitHub 仓库的 Issue 同号 | 分别定位和持有工作区，评论与关闭指向正确对象 |
| MR/PR 已有匹配标记，或发布后响应丢失再重启 | 原生回读已有评论，重复投递不增发。编辑或删除标记后按现有资格重新判断 |
| 本机无可用或干净的 worktree，或审查确需对方补充项目证据 | 本机失败记录含仓库、MR、轮次和原因，初次、重试、重放旧记录均产生零条远端评论或讨论。真实缺证据的 GitLab 发布轮次保留一条指向负责人的状态讨论 |
| 当前 Issue 验收并关闭，另一关联 Issue 仍打开 | 只归还当前任务拥有且确认停用的工作区，保留另一任务的执行 |
| 当前 Issue 已有有效验收、原生关闭与停止凭证，资源归还命令失败 | 业务状态保持 `ended`，以同一次原生关闭和当前所有者重试资源归还 |
| 已开工后移除并重加 ready，先后收到旧决定、同时间戳决定和较晚的有效恢复决定 | 保留移除事实，只有指向当前约定、明确释放 `external_routing` 且时间合格的决定可以放行 |
| 负责人回复问题时仍有手工暂停，或签名委托引用了另一版正文 | 回复只解决对应问题，签名和约定按原生版本核对，未满足授权的工作留在等待 |
| 中间 MR 合并、报告版本变化、最终合并验收分别到达 | 只唤醒与固定版本和条件匹配的任务。报告变化需重核清单，原生合并只满足被授权的交付或验收条件 |
| 重启时原生会话的分配或停止不明，或已停止的普通 Issue 再次瞬态失败 | 保留 Incident 和累计预算。前者禁止分配第二个 worker，后者等待新的有效决定 |
| 多仓事件模式下重复投递一个 MR，或手工合并期间清理失败后重启 | 只回读目标及绑定依赖，消费持久提示并按原所有者重试清理。其他仓库容量和任务不受影响 |
| 只有 todo 标签，或 Issue 已关闭而清单验收证据缺失 | 前者可见且未获执行授权，后者显示 Human Review。读取看板不产生派工、写标签或清理 |
| 父计划成员被要求局部返工，仍有其他成员依赖其旧产物 | 定位受影响成员与消费者，独立验证新版本，保留旧证据并生成新父清单，旧验收不覆盖新清单 |
