# Symphony

Symphony 是一个用 Python 编写的任务调度服务。它监听 GitLab、GitHub 和本地文件中的变化，用同一套状态机调度编码任务和代码审查。负责人可以在原 Issue 或任务文件里回复问题、验收交付。代码审查结果会发布到对应的 MR 或 PR。

维护入口：[架构文档](docs/architecture.md) · [架构决策记录](ADRs.md) · [仓库指引](AGENTS.md)

## 在本地跑一个任务

在仓库根目录运行以下命令。安装需要 Python 3.12 或更高版本和 `uv`。先通过环境变量 `SYMPHONY_EXECUTION_CONFIG` 指定部署端的执行配置文件（见下文）。

```bash
uv sync --locked
demo=$(mktemp -d)
cp -R examples/local/. "$demo/"
printf '示例目录 %s\n' "$demo"
uv run --locked symphony "$demo/WORKFLOW.md" --preflight --issue example-summary
uv run --locked symphony "$demo/WORKFLOW.md" --port 8080
```

预检会打印任务 ID、原始文件位置和当前约定的版本标识。启动服务后，通过终端日志查看执行进度。示例初始为 `ready: false`。在打印出的示例目录里编辑 `tasks/summary.yaml`，把 `ready` 改成 `true` 并保存，服务就会调度它。按 `Ctrl+C` 停止服务。[示例工作流](examples/local/WORKFLOW.md) · [任务文件](examples/local/tasks/summary.yaml)

任务文件里的 `id` 在改名后仍标识同一任务。执行阶段、问题、交付结果和回执写入 `tasks/.symphony-output/`。回答问题时，在任务文件的 `replies` 中新增一项，填写唯一的 `id`、带时区的 `at`、问题 ID（`question`）、当前约定的引用（`contract`）和答复正文（`body`）。

修改 `agreement` 后，需要将 `authorization.agreement` 更新为新约定的 SHA-256。计算时用 UTF-8 编码的 JSON，按键排序，保留 Unicode 原文，不加多余空格。

## 接入 GitLab 或 GitHub

每个仓库使用一份 `WORKFLOW.md`。下面是一个 GitLab 示例，YAML 配置之后的 Markdown 正文是执行器收到的提示词模板。

```markdown
---
id: compiler
tracker:
  kind: gitlab
  assignee: 42
  provider:
    api_url: https://gitlab.example.com
    project_path: team/compiler
    task_workflow: true
    event_driven: true
    webhook_secret: $SYMPHONY_WEBHOOK_SECRET
    finalize_issue: true
    delivery_publisher: 42
    review_lane:
      enabled: true
      reviewer_id: 42
      publisher_id: 42
workspace:
  release_on_close: true
---
根据任务约定完成 {{ issue.identifier }}（{{ issue.title }}）。

{{ issue.description }}
```

示例启用了托管交付。把项目地址和账号 ID 换成实际值。`tracker.assignee` 指定负责人，`review_lane.reviewer_id` 指定手动指派审查时选择的账号。`delivery_publisher` 和 `review_lane.publisher_id` 填同一个实际发布账号的数字 ID。负责人可以使用同一账号。将 `SYMPHONY_WEBHOOK_SECRET` 设为服务环境变量，并在平台的 webhook 设置中填入同一个密钥。

Python 审查命令使用绝对脚本路径时，策略摘要绑定脚本内容的 SHA-256、解释器命令、选项、脚本参数和审查指令。移动相同内容的脚本无需更改策略。脚本须在加载时可读，运行期间保持不变。其他命令沿用完整命令摘要。

迁移旧版按路径计算的回执时，可在 `tracker.provider.review_lane` 中登记旧命令，回读已发布的审查意见和作者回复。保留原 `publisher_id` 和审查指令，按实际路径和独立核实的 64 位小写 SHA-256 填写以下字段。

```yaml
result_command: [python3, /opt/new/helpers/review.py]
previous_result_commands:
  - command: [python3, /opt/old/helpers/review.py]
    sha256: "<已核实的脚本 SHA-256>"
```

仍支持单个对象 previous_result_command。加载配置时，所有旧命令与当前命令只能在脚本绝对路径上有差异，每份脚本都必须与固定摘要一致。服务用当前审查指令和完整旧命令核对原策略及输入版本，仍核对停止凭证、目标分支、发布者、评论原文和必改证据。旧命令不会执行。所有依赖旧反馈的交付收尾后，先移除对应的旧命令配置，再移除旧脚本。

只有目标分支相同且 `head` 提交已变化，旧命令对应的通过意见才会作为历史链接写入 `prior_review`。仅 `base` 变化不算。兼容回读不会把旧意见计入当前版本的 `review`，当前提交仍按原规则核对检查和验收。

GitHub 核对 PR 当前提交的 check runs 和每个 context 的最新 commit status。至少有一项成功，其他检查须成功、中立或跳过，所有 commit status 都须成功。GitLab 默认核对 MR 固定提交上的原生流水线。使用 GitLab 受保护入口时，未单独配置 `delivery_publisher` 的版本化 Issue 使用本机仓库绑定的发布账号。

GitLab 有独立检查发布流程的仓库，可在 `tracker.provider.delivery_checks` 中按状态名称配置发布者数字 ID。服务按配置的发布者读回固定提交上每项检查的最新状态。

检查发布在专用验收分支时，可为该检查设置 `publisher_id` 和 `ref_template`。例如 `candidate: {publisher_id: 42, ref_template: "verify/issue*-{short_sha}-web-*"}`。`{sha}` 代表完整提交，`{short_sha}` 代表前八位。服务同时核对 ref 模板、发布者和完整提交。

启用签名代发时，`delegated_authority.principal` 和 `tracker.assignee` 填同一个平台用户名或同一个数字 ID 字符串。签名授权书中的 `principal` 始终绑定唯一指派人的原生数字 ID。`delegated_authority.publisher` 填实际代发账号的数字 ID，`public_key` 填该授权使用的 Ed25519 公钥。

| 平台 | 仓库与身份 | Webhook 入口和订阅事件 |
| --- | --- | --- |
| GitLab | `project_path` 填 `group/project`。服务通过 `~/.local/bin/glab` 使用仓库绑定的身份。 | `POST /api/v1/webhooks/gitlab`，订阅 Issue、Note 和 Merge Request。 |
| GitHub | 将 `kind` 设为 `github`，用 `repo: owner/name` 替换 `project_path`。GitHub.com 可省略 `api_url`。服务使用 `gh` 的账号。 | `POST /api/v1/webhooks/github`，订阅 `issues`、`issue_comment`、`pull_request`、`pull_request_review` 和 `pull_request_review_comment`。 |

Webhook URL 需要使用平台可访问的服务地址。Symphony 核对密钥和仓库后，按事件里的对象编号从平台重新读取，再更新任务状态。GitLab 和 GitHub 也支持轮询。本地任务直接监听文件。

## 从 Issue 到验收

调度服务使用版本化约定。请使用 `required_labels` 指定路由标签，并按以下顺序发起任务。

1. 在 Issue 正文写清目标和验收条件，指派给唯一负责人。如果工作流指定了 `tracker.assignee`，就指派给该账号。默认按开发任务处理。需要调研或混合任务时，先加 `type:research` 或 `type:mixed`。
2. 负责人加一次 `symphony:ready` 即可启动普通任务。Symphony 会从正文的 Markdown 复选项提取验收条件，正文没有复选项时使用整段正文，并自动发布任务约定摘要。中途修改正文后由负责人用 `amend` 确认新版本。正文内含结构化约定的任务也可以用候选评论确认。
3. 需要决定时，负责人在原 Issue 回答对应问题，或通过调度命令转达决定。执行中的关键进展放在评论里，只有改变约定时才更新正文。收到交付清单后，验收人核对当前版本并按约定合入或添加 `symphony:accept`。验收和代为合入分别授权。

### GitHub 和 GitLab 的托管交付

`tracker.provider.finalize_issue: true` 启用托管交付。服务启动时核对实际发布身份。交付涉及的仓库都要注册到同一服务并启用托管交付。普通工作流可以使用平台批准。托管交付要求独立的 Symphony 审查。

Work 提交清单并停止后，Symphony 按清单中的仓库、PR/MR 和提交启动 Review。也可以在平台上手动指派 reviewer。两个入口共用同一个 Review，谁先触发都只自动审查一次。推送新提交、重新指派和重新提交清单都保留已发布的结论。最终评论被改动或删除时，任务等待核实。

只有负责人明确要求时才追加审查。以 PR/MR 完整 URL 作为 `--issue` 的参数，预览 `--decide rereview`。决定绑定上一条审查评论和本次审查版本。执行前版本变化，需要重新预览。原评论保留在 PR/MR 中。补证后，负责人可用相同命令引用本轮已回读的补证通知，重新审查同一版本。普通评论不触发执行，通知和随后公开回复只作为证据。

### 查询状态和发布决定

用与服务相同的配置和状态目录查询。汇总显示启用中的任务和待归还工作区。点查完整 URL 也能查看历史记录。`--status` 只读 SQLite 快照，`configured` 表示配置。结合平台最新内容核对 `progress`、`restrictions`、`question`、`delivery` 和 `needs_decision`。快照无法证明服务仍在运行。

直接关闭未验收的版本化 Issue 后，停止和收尾完成的任务退出默认汇总。按 URL 可查 `closed_at`、`closed_by`、原约定和交付版本，并用 `accepted`、`cancelled` 和 `finalized` 核对验收决定、正式取消及收尾归档。仍在等待停止凭据、外部动作回读或工作区归还的任务继续显示，`pending_actions` 列出尚未确认的动作。

```sh
symphony SERVICE.md --state-dir ./state --status
symphony SERVICE.md --state-dir ./state --status "$ISSUE_URL"
printf '%s\n' '{}' | symphony SERVICE.md --state-dir ./state --issue "$ISSUE_URL" --decide start
```

第三条命令只预览开工决定。配置 `SYMPHONY_EXECUTION_CONFIG` 并以工单唯一负责人的身份运行。核对用户授权、项目、约定和清单版本后，使用同一输入追加 `--apply <fingerprint>` 才发布决定。开工通过 `symphony:todo` 发现工单，授权来自指向该版本的负责人评论。结果未知时先回读。用户也能直接贴 `symphony:ready`。两种入口共用同一份约定。

| 动作 | 标准输入 |
| --- | --- |
| `start`、`pause`、`accept` | `{}`，分别授权开工、暂停、确认当前清单 |
| `amend` | `{}` 重签当前正文，或 `{"description":"新的完整正文"}` 更新并重签。两种输入均可加纯文本 `reason` |
| `reply` | `{"body":"已确认的答复"}`，绑定待答问题 |
| `resume` | `{"restrictions":["限制标识"]}`，外部条件恢复时可释放 `question`。待决策问题用 `reply` |
| `budget` | `{"add_ms":3600000}`，把当前约定的累计用时预警阈值提高一小时。只接受正整数毫秒数，截止时间不变 |
| `rework` | `{"criteria":["原验收项"],"reason":"证据与预期"}` |
| `cancel` | `{"reason":"取消原因"}` |
| `rereview` | `{}`，对已发布结论或当前等待补证的开放 PR/MR 追加一次审查 |

中途改约先预览 `--decide amend`。核对旧约定 `previous_contract`、新约定 `data`、是否写入正文 `description_changed` 和将补齐的路由标签 `add_labels`。获得授权后用相同输入追加 `--apply <fingerprint>`。两步都会检查交付仓、执行能力和前置工单。已生效且路由正常的约定无需重签。正文或授权发生变化时重新预览。

正文、标签和决定评论是分开的平台请求。结果不明时先回读工单，若目标正文已写入但授权缺失，核实内容后用 `{}` 重新预览。记录成功只证明新约定已生效。检出、用量、暂停、用时阈值和在途等待保留。查看 `--status` 确认各项限制与实际续办阶段。

一张 Issue 可关联同一平台、同一站点下已登记仓库的多个 PR/MR。单个本仓交付可省略仓库列表。跨仓或多个交付时，在正文增加以下段落，每个 PR/MR 各列一行。清单依次使用 `code-1`、`code-2` 等 ID。每项列出实际覆盖的验收条件，合计须覆盖全部条件。

```markdown
## 交付仓库
- `group/service`
- `group/client`
```

开工预览和提交都会核对前置条件。正文可使用 `## 前置工单` 小节，每行按 ``- `group/project#12` `` 的列表格式声明一个同站点工单。已有版本化约定沿用 `dependencies`。工单须关闭，PR/MR 须合并。通过注册检查后才会读目标状态。

工作流的 `tracker.provider.execution_capabilities` 是当前项目可用的能力名称列表。`tracker.provider.required_capabilities` 按工单标签指定各交付仓库必须具备的能力，`*` 匹配所有工单。例如 `{"compute": ["accelerator"]}` 表示带 compute 标签的工单要求每个交付项目都声明 accelerator。未配置时不增加能力要求。

由工单所在仓库提供、依赖开发检出的能力使用 `required_checkout_capabilities`，同样按标签映射。即使交付物全部在其他仓库，也只检查来源仓库的 `execution_capabilities` 及其 `issue_execution_capabilities` 中该工单的补充能力，例如 `{"12": ["accelerator"]}`。纯调研没有开发检出。单张工单的补充能力不授予其他工单，也不替代各交付仓库的能力检查。

新交接在工具参数顶层填写下列字段。历史问题沿用原有消息和回复标识。

- `decision` 需要 `decision_point`、`why_escalated`、2 至 3 个 `options`（每项包含 `label`、`impact`、布尔值 `recommended`，恰好推荐一项）和 `acceptance_impact`（布尔值 `changes_acceptance` 与字符串 `detail`）。涉及验收变更须明确说明并等待批准，禁止推荐降低标准。
- `blocked` 需要 `missing_condition`、`verified_so_far`、`resume_trigger`。

Work 用 `task_handoff` 的 `progress`、`decision` 和 `blocked` 记录进展、请求决定和报告外部条件。完成后用 `workflow_submit` 提交 `items` 与自包含的 `summary`。报告项可直接提供 `body`。GitHub PR 和 GitLab MR 都沿用清单的 `kind: mr`，提供完整 URL 和提交 ID。

启用公开审查时，补证缺口和已确认事项须使用不含链接、本地路径、尖括号和 @ 提及的纯文本。若 `review_finish` 拒绝内容，在同一轮修正后重新提交。旧待发项会在投递前执行相同校验。已失效的补证请求停止投递。

`agent.review_notice_retries` 限制每条审查补证通知首次尝试后的重试次数，默认 3 次，设为 0 时只尝试一次。重启保留次数。写入结果未确认时只回读原评论。确定性校验失败或重试耗尽后，查看 `--status` 中的 `error`。先核对原生评论和发布权限，再根据当前版本与指派情况处理失败的审查。

审查给出有位置、证据和影响的必改项时，Symphony 将尚未回应的意见交回 Work 一次。开发者修正或有据拒绝后，在 PR/MR 回复，在新的交付摘要中单独一行附上回复的完整 URL。版本变化后重新核对清单和检查。旧审查只作历史依据，分歧由验收人裁决。

新建的托管开发约定在验收人合入全部交付，或明确确认当前清单且全部合入后收尾。调研和混合任务需要明确验收。已有结构化约定沿用其条款。服务把结论与验证依据归档到 Issue 正文，回读关闭状态、发布身份和归档内容后再归还工作区。

开工和验收由负责人决定，调度会话按明确授权转达。使用同一账号时，平台记录无法区分本人和代操作的会话。所有调度命令均不执行合入。

Work 按任务累计运行时间和自动重试退避时间。停止执行后等待仿真、合并和验收时停表。达到 `agent.run_budget_ms`（默认 6 小时）只预警，仍可继续运行、重新领取和续办。已有约定和追加记录沿用原阈值。升级后自动解除旧的 `budget` 限制，其他限制照常生效。单次执行独立受 `turn_timeout_ms` 约束。Review 的超时规则不变。

`--status` 显示累计用时 `used_ms`、当前阈值 `budget_ms` 及是否曾预警或已达到阈值 `budget_warned`。负责人仍可用 `budget` 决定提高阈值，用 `deadline` 单独延长截止时间（`data.deadline` 为 Unix 毫秒）。计划成员发生持久故障时，负责人可在对应的 `task-decision` 中用 `resume` 点名当前的 `restriction` 故障标识。服务会先核对原生停止凭证。

升级前先停止仍在运行的跨仓计划成员。新版保留计划和成员历史供读取，停止派工和发布，并拦截含旧计划约定的 Issue。

## 事件通知

在服务清单顶层为每个接收方配置一个渠道。没有配置时不产生通知。以下示例使用安装包自带的 Codex 渠道，在部署时替换命令路径、现有会话 ID、项目目录和通知指令文件。

```yaml
notifications:
  team:
    command: [/opt/symphony/venv/bin/symphony-notify-codex, --thread, THREAD_ID, --cwd, /work/project, --instructions, /etc/symphony/notice.md]
    work: [decision, blocked, failure, acceptance, completed, budget_warning]
    review: [evidence, failure, completed]
    service: [failure]
    retries: 3
    busy_retries: 180
    timeout_seconds: 230
```

- `budget_warning` 在 Work 首次达到累计用时阈值时报告工单、用时和阈值。每个订阅渠道按工单去重。改约、提高阈值后再次超额或重启不重复提醒。升级时已超额的任务只显示当前状态。
- `work` 订阅待决定、外部阻塞、故障、待验收和收尾完成。待验收使用当前清单的检查和审查证据。创建 MR、等待 CI、用户暂停和正常返工不触发通知。
- `review` 订阅独立审查的补证、故障和已发布结论。清单中的 MR 缺证据时走开发阻塞，审查完成只由所属任务报告交付结果。
- 应用配置时重启服务。渠道名标识一个收件方。删除渠道会暂停它的待发动作，恢复同名渠道时仍会核对问题和版本。更换接收方请使用新名称。

`symphony SERVICE.md --notifications` 只读查询任务通知和渠道回执。启动时恢复未决动作，不回放历史完成任务。`blocked` 表示超过自动重试上限，`obsolete` 表示发送前已失效。修复渠道后先按事件 ID 核实收件方是否已经收到。回执只证明投递，不代表读过、验收或合入。

`symphony SERVICE.md --test-notification team` 会向选定渠道发送一条测试消息。若由 systemd 管理，可把 `symphony SERVICE.md --notify-service-failure` 配置成使用绝对路径的 `ExecStopPost`。它只在 `SERVICE_RESULT` 指示失败时向订阅服务异常的渠道尝试发送一次，不依赖任务库。主机断电或配置无法加载时无法保证送达。

其他渠道可使用任意可执行命令，参数数组直接启动进程。标准输入是一组 JSON 事件，每批最多八条。事件包含 `id`、`kind`、`event`、`title`、`phase` 及适用的链接、问题或交付证据。命令按事件 ID 去重，重试时回读原结果。标准输出是事件 ID 到非空回执字符串的 JSON 对象。服务分别确认每一项，漏回执时先复核任务，撤下过期项。仍有效但没有回执的项按 `retries` 重试。只向获准接收任务数据的程序派发。

Codex 通知中心正忙时，待决策、阻塞和故障消息在 Symphony 等待。会话空闲后，渠道按当前事件 ID 复核，任务恢复后的旧消息不再提交。已开始的回合由 Codex 处理，渠道从最近 32 个回合核实真实回执。服务异常和测试消息不依赖任务库。

服务为任务通知传入 `SYMPHONY_NOTIFICATION_STATE_DIR` 和 `SYMPHONY_NOTIFICATION_CHANNEL`。独立运行 `symphony-notify-codex` 时可用 `--state-dir` 指定同一状态目录。若渠道确认余下的消息均未提交且接收方正忙，可以返回 `{"busy":true,"receipts":{}}`，在 `receipts` 中保留已送达项。每次忙碌回报后，服务等待 5 秒，重新检查尚未提交的项。忙碌重试由 `busy_retries` 单独限制，默认 180 次，设为 0 时只尝试一次。耗尽后未送达项标为 `blocked`。

## 配置执行适配器

工作区和执行器均在调度服务本机运行。普通开发任务通过 `hooks.after_create` 准备 Git 检出。需要复用外部工作区管理器时，改用成对的 `workspace.issue_checkout_command` 与 `workspace.issue_cleanup_command`。宿主以单个 `$1` JSON 参数传入工单、授权项目、领取标识和上次回执。前者返回含绝对 `path` 的 JSON 回执，后者按同一归属幂等释放。纯调研跳过开发检出。`agent.finalization_retries` 约束关闭和归还的重试次数，默认 1，设为 0 时只执行首次尝试。耗尽后核实失败原因，通过 `resume` 释放 `finalization`。启动前和结束后的附加钩子已退役。曾在 SSH worker 上运行的任务，确认停止后进入本机派工。升级前仍须停止远端在途执行并核对凭证。

外部检出有容量上限时，可加配 `workspace.issue_capacity_command`。该命令接收与领取命令相同的工单信息，只读核对全部交付项目。首次预检中的领取标识是临时值，已有租约沿用登记标识。命令输出 `{"available":true}` 表示资源可用，输出 `{"wait_for_capacity":"原因和恢复条件"}` 表示等待（非空字符串，最多 512 个字符）。实际领取时若名额已被占用，领取命令也可以返回同一等待结果。归属异常、配置错误或其他故障应以非零状态退出。等待期间保留已有检出，释放执行名额，服务每 15 秒复查资源，重新领取时复核平台授权。

由服务管理员在仓库外创建 JSON 文件，将其绝对路径设为服务环境变量 `SYMPHONY_EXECUTION_CONFIG`。单仓和多仓服务均在启动和预检时读取它。移除工作流中的 `agent.backend`，将命令、模型和审查模型迁入适配器的 `options`。更换适配器前暂停派工并等待现有执行停止，再重启服务。

内置执行适配器为 `symphony.transports:CodexAdapter` 和 `symphony.cursor_native:CursorAdapter`。从 OMP 升级时，先在旧部署停止现有执行，再切换适配器。保留原 Python 状态目录以读取已写入 SQLite 的 OMP 执行历史。外部 Elixir 和 OMP 日志应单独留档。已有待答记录沿用普通通知流程。

Codex 适配器默认以 bypass 模式启动和恢复会话，允许完整文件系统访问，并且不请求交互审批。部署可在 `options` 中显式设置 `thread_sandbox` 和 `approval_policy`，例如 `workspace-write` 和 `never`。

执行配置的 `options.models` 可以登记可选模型：每个条目提供 `model` 和可选的 `effort`，例如 `{"fast": {"model": "provider/fast", "effort": "low"}}`。Work 任务在 Issue 上带有一个 `symphony:model:<key>` 标签时，`ExecutionBinding` 会把对应设置合并进这次会话的适配器选项，因此从 `self.options` 读取 `model` 和 `effort` 的适配器都可按标签选择模型。同一任务有多个模型标签或标签未登记时拒绝启动；未带标签时保持适配器自身的默认值，审查任务不按标签改写选项。`options.models` 在启动和预检时校验。

以下是配置结构示例。将模块和类替换为服务 Python 环境中已安装的实现。

```json
{
  "adapter": "deployment_adapter:WorkerAdapter",
  "options": {},
  "turn_timeout_ms": 3600000,
  "pass_env": []
}
```

适配器继承 [ExecutionAdapter](symphony/execution_adapter.py)，实现会话创建和配置预检。工厂返回的会话满足 `SessionView` 协议，宿主负责调用会话方法和读取元数据。外部实现可以继承 `Session`，在构造器中给 `model`、`effort`、`pid`、`can_halt` 赋值。适配器把工具输出转为宿主回调，由 Symphony 校验并登记交付。回调返回 JSON 值。

适配器显式声明恢复能力，Symphony 先核对已记录的适配器身份、宿主和停止凭证。身份由实现、选项和透传变量名决定。旧记录的身份不匹配时保留现场供核对。

`pass_env` 列出执行进程需要继承的服务环境变量名。将凭据保留在服务环境中。部署配置可以加载 Python 代码，应由服务管理员维护。工作流仍负责工作区钩子、累计用时预警阈值和并发数。

## 运行与开发

单仓配置可用 `uv run --locked symphony ./WORKFLOW.md --preflight --issue 42` 定向检查一个 Issue。多仓服务在 `SERVICE.md` 的 YAML 头部列出 `repositories`，每项包含唯一的 `id` 和相对于服务文件的 `workflow` 路径。

```bash
uv run --locked symphony ./SERVICE.md --preflight
uv run --locked symphony ./SERVICE.md --state-dir ./service-state --port 8080 --json-log
```

服务清单可通过 `claim_urls` 限制新领取的任务，按完整 URL 匹配。省略的类别照常派工，空列表暂停该类别。例如 `{"claim_urls":{"review":[],"work":["https://gitlab.example/team/repo/-/issues/7"]}}` 只允许这一单 Work 领取。移除 `work` 键可恢复全部 Work，继续暂停 Review。修改自动重载，不中止现有执行，不改变工单授权、审查要求和交付记录。

`--shadow` 用独立日志观察事件。使用 `--drain-file PATH` 时，该文件存在期间服务继续接收事件，停止新派工，处理在途交付与收尾，并回读结果未知的写入。

扩展平台时，实现 `TaskPlatform` 的 `listen`、`read`、`state_callbacks` 和 `readback`，并注册平台实例。状态机根据事件决定下一步。运行时把状态与待执行的回调一起写入 SQLite，重试时按操作 ID 核对上次结果。[平台接口](symphony/platform.py) · [任务状态机](symphony/lifecycle.py) · [运行时](symphony/runtime.py)

### 开发检查

在仓库根目录运行。项目的默认写法、允许的例外和正反例见 [Python 工程子集](docs/python-subset.md)。需要 Make、uv 和 Node.js（供 Pyright 使用）。命令通过 `uv.lock` 安装开发依赖。

```bash
make check-static
make check
```

`make check-static` 运行以下三项检查。CI 使用 `make check`，静态检查通过后运行完整 pytest。单独构建发行包可用 `uv build`。

| 检查 | 范围与修复入口 |
|---|---|
| Ruff | 检查基础错误及工程子集，包括动态执行、可识别的动态导入、共享默认值、Any 接口和无意义的 lambda 转发。诊断包含源码位置和规则编号。 |
| Pyright | 检查领域模型、平台回调、执行适配器接口、两种内置会话工厂的静态用例。新增适配器时，通过[会话契约用例](tests/typing_sessions.py) 核对宿主读取的属性、调用的方法和回调返回类型。 |
| Import Linter | 检查状态迁移核心与平台、执行及持久化模块的依赖边界，以及执行宿主到具体 CLI 的依赖链。平台变化通过 `TaskEvent` 进入 [advance](symphony/lifecycle.py)，执行工具通过 [ExecutionBinding](symphony/execution_adapter.py) 装配。 |

自动重试的次数、耗尽后是否给其他工作项机会，仍需按 [ADR-005](ADRs.md#adr-005) 验证行为。发布操作的回读见 [队列回归测试](tests/test_repair_runtime.py)。

## 从 Elixir 服务切换

为候选 wheel 使用独立的安装路径和状态目录，保留旧版可执行文件和原日志。使用生产 `SERVICE.md` 的环境运行 `symphony SERVICE.md --preflight`，核对各仓库身份、监听方式和构建。生产端口可继续由 Apache 提供原入口。

切换前先暂停旧版的新派工和 Review 发现，核对在途执行、待处理写入和工作区所有权。停止 Elixir 后，用 `symphony SERVICE.md --port 8092 --state-dir ./python-state --drain-file ./pause-claims --json-log` 启动候选版。将平台的 webhook 或反向代理直接指向新服务，核对启动日志和原生回读，再撤下暂停文件。

切换时将 `tracker.provider.ready_since` 设为本次接管的时间，使用带时区的 ISO 8601 值。接管时间之前的就绪标签须按既有候选评论回读，之后的就绪标签可直接确认普通 Issue 正文。


回退前设置暂停文件并核对在途执行和写入，再停止 Python，使用原状态目录启动 Elixir。核对旧版构建和监听恢复后，将 webhook 指回旧服务。为两个进程分别保留各自的状态目录。

## 许可证

MIT
