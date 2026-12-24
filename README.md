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
  assignee: alice
  provider:
    api_url: https://gitlab.example.com
    project_path: team/compiler
    task_workflow: true
    event_driven: true
    webhook_secret: $SYMPHONY_WEBHOOK_SECRET
    delivery_publisher: 85
    review_lane:
      enabled: true
      reviewer_id: 42
workspace:
  release_on_close: true
---
根据任务约定完成 {{ issue.identifier }}（{{ issue.title }}）。

{{ issue.description }}
```

把示例中的项目地址、用户名和两个数字 ID 换成实际值。`delivery_publisher` 是可发布交付清单的账号 ID，`reviewer_id` 是接收自动 Review 指派的用户 ID。将 `SYMPHONY_WEBHOOK_SECRET` 设为服务环境变量，并在平台的 webhook 设置中填入同一个密钥。

使用 GitLab 受保护入口时，未单独配置 `delivery_publisher` 的版本化 Issue 使用本机仓库绑定中的账号来发布交付清单。`symphony:accept` 仍由约定的验收人添加。

GitLab 的 MR 交付核对项目原生流水线在固定提交上的成功结果和技术 Review。有独立检查发布流程的仓库，可在 `tracker.provider.delivery_checks` 中用「状态名称 → GitLab 发布者数字 ID」声明必需项。服务在 MR 的固定提交上，按配置的发布者读回每项最新状态。普通工作流接受正式批准或 Symphony 已停机的固定版本 Review。启用下方托管交付后，每条 MR 必须有独立自动审查凭证。普通讨论和平台批准不能代替这次审查。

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
2. 负责人加一次 `symphony:ready` 即可启动普通任务。Symphony 会从正文的 Markdown 复选项提取验收条件，正文没有复选项时使用整段正文，并自动发布任务约定摘要。贴标后修改正文时，负责人需重新贴标确认新版本。正文内含结构化约定的任务继续用候选评论确认。
3. 需要决定时，负责人在原 Issue 回答对应问题，或通过调度命令转达决定。执行中的关键进展放在评论里，只有改变约定时才更新正文。收到交付清单后，验收人核对当前版本并按约定合入或添加 `symphony:accept`。验收和代为合入分别授权。

**自动 Review** 由 MR 或 PR 的 reviewer 指派触发。开启结果发布时，最终评论带有 `symphony-review` 标记。标记避免重复调度。技术审查凭证另行绑定实际提交和审查版本。普通工作流删除标记后会重新核对审查条件。启用下述 GitLab 自动收尾后，已发布最终结果的 MR 丢失凭证时等待核实。领取工作区失败时，原因记入本地日志，该轮向远端写入的评论数为零。



### GitLab 调度与收尾

用与服务相同的配置和状态目录查询。汇总显示启用中的任务和待归还工作区。点查完整 URL 也能查看历史记录。`--status` 只读 SQLite 快照，`configured` 表示配置。结合 GitLab 最新内容核对 `progress`、`restrictions`、`question`、`delivery` 和 `needs_decision`。快照无法证明服务仍在运行。

```sh
symphony SERVICE.md --state-dir ./state --status
symphony SERVICE.md --state-dir ./state --status "$ISSUE_URL"
printf '%s\n' '{}' | symphony SERVICE.md --state-dir ./state --issue "$ISSUE_URL" --decide start
```

第三条命令只预览。配置 `SYMPHONY_EXECUTION_CONFIG` 并以工单唯一负责人的身份运行。核对用户授权、项目、约定和清单版本后，使用同一输入追加 `--apply <fingerprint>` 才发布决定。开工通过 `symphony:todo` 发现工单，授权来自指向该版本的负责人评论。结果未知时先回读。用户也能直接贴 `symphony:ready`。两种入口共用同一份约定。

| 动作 | 标准输入 |
| --- | --- |
| `start`、`pause`、`accept` | `{}`，分别授权开工、暂停、确认当前清单 |
| `reply` | `{"body":"已确认的答复"}`，绑定待答问题 |
| `resume` | `{"restrictions":["限制标识"]}`，外部条件恢复时可释放 `question`。待决策问题用 `reply` |
| `rework` | `{"criteria":["原验收项"],"reason":"证据与预期"}` |
| `cancel` | `{"reason":"取消原因"}` |

一张 Issue 可关联同一 GitLab 站点已登记项目的多个 MR。单个本仓 MR 可省略仓库列表。跨仓或多个 MR 时，在正文增加以下段落，按 MR 各列一行。清单依次使用 `code-1`、`code-2` 等 ID。每项列出实际覆盖的验收条件，合计须覆盖全部条件。

```markdown
## 交付仓库
- `group/service`
- `group/client`
```

启用 `tracker.provider.finalize_issue: true` 时，`tracker.assignee` 和 `tracker.provider.delivery_publisher` 填 GitLab 数字 ID，可以使用同一账号。启用自动 Review 发布，`review_lane.publisher_id` 使用交付账号 ID。预检核对配置，服务启动时核对实际登录账号。Work 只报告进展、请求决定和提交交付清单。开工和验收由负责人决定，调度会话按明确授权转达。使用同一账号时，GitLab 记录无法区分本人和代操作的会话。

新生成的开发约定在验收人合入全部交付或明确确认当前清单并完成合入后收尾。调研和混合任务需要明确验收。已有结构化约定按其自身条款执行。Work 用 `task_handoff` 的 `progress`、`decision` 和 `blocked` 分别记录进展、请求决定和报告外部条件。全部完成后用 `workflow_submit` 提交 `items` 与自包含的 `summary`。报告项可直接提供 `body`，MR 项提供完整 URL 和提交 ID。正文在收尾时归档结论与验证依据。由服务关闭的工单须同时核对发布身份与归档内容，误关单会保留工作区。

自动审查有必改项和可核实证据时，原 MR 返回 Work 一次。修正或有据拒绝后，开发者在 MR 回复，在新的交付摘要中单独一行附上该回复的完整 URL。发生版本变化时重新核对清单和检查。旧审查只作历史依据，分歧由当前版本的验收人裁决。所有调度命令均不执行合入。

执行预算包含运行和自动重试退避的时间。执行器确认停止后，等待人工合并和验收期间停表。负责人可以在当前约定下用 `budget` 决定追加 `add_ms`，用 `deadline` 决定单独延长截止时间（`data.deadline` 为 Unix 毫秒）。计划成员发生持久故障时，负责人可在对应的 `task-decision` 中用 `resume` 点名当前的 `restriction` 故障标识。服务会先核对原生停止凭证。

升级前先停止仍在运行的跨仓计划成员。新版保留计划和成员历史供读取，停止派工和发布，并拦截含旧计划约定的 Issue。

## 配置执行适配器

工作区和执行器均在调度服务本机运行。普通开发任务通过 `hooks.after_create` 准备 Git 检出。需要复用外部工作区管理器时，改用成对的 `workspace.issue_checkout_command` 与 `workspace.issue_cleanup_command`。宿主以单个 `$1` JSON 参数传入工单、授权项目、领取标识和上次回执。前者返回含绝对 `path` 的 JSON 回执，后者按同一归属幂等释放。纯调研跳过开发检出。`agent.finalization_retries` 约束关闭和归还的重试次数，默认 1，设为 0 时只执行首次尝试。耗尽后核实失败原因，通过 `resume` 释放 `finalization`。启动前和结束后的附加钩子已退役。曾在 SSH worker 上运行的任务，确认停止后进入本机派工。升级前仍须停止远端在途执行并核对凭证。

由服务管理员在仓库外创建 JSON 文件，将其绝对路径设为服务环境变量 `SYMPHONY_EXECUTION_CONFIG`。单仓和多仓服务均在启动和预检时读取它。移除工作流中的 `agent.backend`，将命令、模型和审查模型迁入适配器的 `options`。更换适配器前暂停派工并等待现有执行停止，再重启服务。

内置执行适配器为 `symphony.transports:CodexAdapter` 和 `symphony.cursor_native:CursorAdapter`。从 OMP 升级时，先在旧部署停止现有执行，再切换适配器。保留原 Python 状态目录以读取已写入 SQLite 的 OMP 执行历史。外部 Elixir 和 OMP 日志应单独留档。已有待答记录沿用普通通知流程。

Codex 适配器默认以 bypass 模式启动和恢复会话，允许完整文件系统访问，并且不请求交互审批。部署可在 `options` 中显式设置 `thread_sandbox` 和 `approval_policy`，例如 `workspace-write` 和 `never`。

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

`pass_env` 列出执行进程需要继承的服务环境变量名。将凭据保留在服务环境中。部署配置可以加载 Python 代码，应由服务管理员维护。工作流仍负责工作区钩子、任务预算和并发数。

## 运行与开发

单仓配置可用 `uv run --locked symphony ./WORKFLOW.md --preflight --issue 42` 定向检查一个 Issue。多仓服务在 `SERVICE.md` 的 YAML 头部列出 `repositories`，每项包含唯一的 `id` 和相对于服务文件的 `workflow` 路径。

```bash
uv run --locked symphony ./SERVICE.md --preflight
uv run --locked symphony ./SERVICE.md --state-dir ./service-state --port 8080 --json-log
```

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
