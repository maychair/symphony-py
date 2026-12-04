# Symphony

Symphony 是一个用 Python 编写的任务调度服务。它监听 GitLab、GitHub 和本地文件中的变化，用同一套状态机调度编码任务、代码审查和跨仓计划。负责人可以在原 Issue 或任务文件里回复问题、验收交付。代码审查结果会发布到对应的 MR 或 PR。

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

预检会打印任务 ID、原始文件位置和当前约定的版本标识。服务启动后，打开 `http://127.0.0.1:8080/` 查看任务看板。示例初始为 `ready: false`。在打印出的示例目录里编辑 `tasks/summary.yaml`，把 `ready` 改成 `true` 并保存，服务就会调度它。按 `Ctrl+C` 停止服务。[示例工作流](examples/local/WORKFLOW.md) · [任务文件](examples/local/tasks/summary.yaml)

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

GitLab 的 MR 交付核对项目原生流水线在固定提交上的成功结果和技术 Review。有独立检查发布流程的仓库，可在 `tracker.provider.delivery_checks` 中用「状态名称 → GitLab 发布者数字 ID」声明必需项。服务在 MR 的固定提交上，按配置的发布者读回每项最新状态。正式批准和 Symphony 已停机的固定版本 Review 结果都可提供技术审查凭证。

检查发布在专用验收分支时，可为该检查设置 `publisher_id` 和 `ref_template`。例如 `candidate: {publisher_id: 42, ref_template: "verify/issue*-{short_sha}-web-*"}`。`{sha}` 代表完整提交，`{short_sha}` 代表前八位。服务同时核对 ref 模板、发布者和完整提交。

启用签名代发时，`delegated_authority.principal` 和 `tracker.assignee` 填同一个平台用户名或同一个数字 ID 字符串。签名授权书中的 `principal` 始终绑定唯一指派人的原生数字 ID。`delegated_authority.publisher` 填实际代发账号的数字 ID，`public_key` 填该授权使用的 Ed25519 公钥。

| 平台 | 仓库与身份 | Webhook 入口和订阅事件 |
| --- | --- | --- |
| GitLab | `project_path` 填 `group/project`。服务通过 `~/.local/bin/glab` 使用仓库绑定的身份。 | `POST /api/v1/webhooks/gitlab`，订阅 Issue、Note 和 Merge Request。 |
| GitHub | 将 `kind` 设为 `github`，用 `repo: owner/name` 替换 `project_path`。GitHub.com 可省略 `api_url`。服务使用 `gh` 的账号。 | `POST /api/v1/webhooks/github`，订阅 `issues`、`issue_comment`、`pull_request`、`pull_request_review` 和 `pull_request_review_comment`。 |

Webhook URL 需要使用平台可访问的服务地址。Symphony 核对密钥和仓库后，按事件里的对象编号从平台重新读取，再更新任务状态。GitLab 和 GitHub 也支持轮询。本地任务直接监听文件，Linear、Jira、Asana 和 `memory` 接入各自的轮询来源。

## 从 Issue 到验收

启用 `task_workflow` 后，可按以下顺序发起任务。

1. 在 Issue 正文写清目标和验收条件，指派给唯一负责人。如果工作流指定了 `tracker.assignee`，就指派给该账号。默认按开发任务处理。需要调研或混合任务时，先加 `type:research` 或 `type:mixed`。可加 `symphony:todo` 将任务放上看板。
2. 负责人加一次 `symphony:ready` 即可启动普通任务。Symphony 会从正文的 Markdown 复选项提取验收条件，正文没有复选项时使用整段正文，并自动发布任务约定摘要。贴标后修改正文时，负责人需重新贴标确认新版本。正文内含结构化约定的任务继续用候选评论确认。
3. 执行期间需要补充信息时，负责人在原 Issue 回复问题。收到交付清单后，验收人核对当前版本并添加 `symphony:accept`。约定允许自动关闭时，服务关闭当前 Issue。启用 `workspace.release_on_close` 后，该 Issue 可以独立归还自己的工作区。

**自动 Review** 由 MR 或 PR 的 reviewer 指派触发。开启结果发布时，最终评论带有 `symphony-review` 标记。任何账号留下的有效标记都表示该 MR 或 PR 已审查，后续推送也沿用这个结果。删除评论或编辑掉标记后，服务重新检查指派和审查条件。领取工作区失败时，原因记入本地日志，该轮向远端写入的评论数为零。


**跨仓计划** 可以让一个成员使用另一个成员已经验证或交付的产物。父任务汇总各成员的固定版本供验收。局部返工时，只重开受影响的成员和依赖该产物的成员。

执行预算包含运行和自动重试退避的时间。执行器确认停止后，等待人工合并和验收期间停表。负责人可以在当前约定下用 `budget` 决定追加 `add_ms`，用 `deadline` 决定单独延长截止时间（`data.deadline` 为 Unix 毫秒）。计划成员发生持久故障时，负责人可在对应的 `task-decision` 中用 `resume` 点名当前的 `restriction` 故障标识。服务会先核对原生停止凭证。

## 配置执行适配器

由服务管理员在仓库外创建 JSON 文件，将其绝对路径设为服务环境变量 `SYMPHONY_EXECUTION_CONFIG`。单仓和多仓服务均在启动和预检时读取它。移除工作流中的 `agent.backend`，将命令、模型和审查模型迁入适配器的 `options`。更换适配器前暂停派工并等待现有执行停止，再重启服务。

内置执行适配器为 `symphony.transports:CodexAdapter` 和 `symphony.cursor_native:CursorAdapter`。从 OMP 升级时，先在旧部署停止现有执行，再切换适配器。保留原状态目录以读取既有 OMP 执行历史。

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

适配器继承 [ExecutionAdapter](symphony/execution_adapter.py)，实现会话创建和配置预检。工厂返回的会话满足 `SessionView` 协议，宿主负责调用会话方法和读取元数据。外部实现可以继承 `Session`，在构造器中给 `model`、`effort`、`pid`、`can_halt` 赋值。适配器把工具输出转为宿主回调，由 Symphony 校验并登记交付。回调返回 JSON 值，例如 Jira 项目列表返回数组。

适配器显式声明恢复能力，Symphony 先核对已记录的适配器身份、宿主和停止凭证。身份由实现、选项和透传变量名决定。旧记录的身份不匹配时保留现场供核对。

`pass_env` 列出执行进程需要继承的服务环境变量名。将凭据保留在服务环境中。部署配置可以加载 Python 代码，应由服务管理员维护。工作流仍负责工作区钩子、任务预算和并发数。

## 配置评论 Judge

Judge 默认关闭。要启用，在仓库外创建 JSON 文件，将绝对路径设为调度服务的 `SYMPHONY_JUDGE_CONFIG`。通过服务环境注入 `SYMPHONY_JUDGE_API_KEY`。JSON 文件只填写模型和行为选项。

```json
{"model": "<部署选择的 Decisions API 模型>", "mode": "shadow", "timeout_seconds": 15}
```

- Judge 向 OpenAI Decisions API 发送合格的负责人评论和相关的已发布问题。首次启用时，仍开放的任务中晚于当前授权的历史评论也可能进入判定。启用前确认这些文本可以发给该 API。[模型支持范围](https://developers.openai.com/api/docs/guides/decisions)
- `shadow` 是默认模式，记录判定并沿用现有评论规则。核对记录后，将模式设为 `active` 并重启调度服务。已记录的影子判定不会自动生效。命令行 `--shadow` 使用独立观察日志，不调用 Judge。
- `active` 通过现有任务规则应用暂停、恢复和答复。明确的暂停、恢复命令和结构化决定仍由原规则处理。每个评论版本和约定最多发起一次请求。遇到无法判定、请求失败或上下文过期，任务等待新的有效输入。
- `timeout_seconds` 大于 0 且不超过 60，默认 15。SQLite 日志记录评论版本、约定版本、问题引用和处理结果。

## 运行与开发

单仓配置可用 `uv run --locked symphony ./WORKFLOW.md --preflight --issue 42` 定向检查一个 Issue。多仓服务在 `SERVICE.md` 的 YAML 头部列出 `repositories`，每项包含唯一的 `id` 和相对于服务文件的 `workflow` 路径。

```bash
uv run --locked symphony ./SERVICE.md --preflight
uv run --locked symphony ./SERVICE.md --state-dir ./service-state --port 8080 --json-log
```

`/runtime` 显示运行状态。`GET /api/v1/state?repository=ID` 返回指定仓库的构建、队列和执行信息。查询同号 Issue 与 MR 时，使用 `GET /api/v1/runs/42?repository=ID&kind=issue` 或 `kind=mr`，GitHub PR 使用 `kind=pr`。`--shadow` 用独立日志观察事件。使用 `--drain-file PATH` 时，该文件存在期间服务继续接收事件，停止新派工，处理在途交付与收尾，并回读结果未知的写入。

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
| Pyright | 检查领域模型、平台回调、执行适配器接口、三种内置会话工厂的静态用例和 Judge 模块。新增适配器时，通过[会话契约用例](tests/typing_sessions.py) 核对宿主读取的属性、调用的方法和回调返回类型。 |
| Import Linter | 检查状态迁移核心与平台、执行及持久化模块的依赖边界，以及执行宿主到具体 CLI 的依赖链。平台变化通过 `TaskEvent` 进入 [advance](symphony/lifecycle.py)，执行工具通过 [ExecutionBinding](symphony/execution_adapter.py) 装配。 |

自动重试的次数、耗尽后是否给其他工作项机会，仍需按 [ADR-005](ADRs.md#adr-005) 验证行为。Webhook 的现成正例见 [队列回归测试](tests/test_repair_runtime.py)。

## 从 Elixir 服务切换

为候选 wheel 使用独立的安装路径和状态目录，保留旧版可执行文件和原日志。使用生产 `SERVICE.md` 的环境运行 `symphony SERVICE.md --preflight`，核对各仓库身份、监听方式和构建。生产端口可继续由 Apache 提供原入口。

切换与回退时，用 `symphony SERVICE.md --port 8093 --state-dir ./handover --ingress-route ./webhook-target` 启动独立的 webhook 入口。让 Apache 把原 webhook 路径转到这个端口。路由文件应通过原子重命名更新，内容为 `hold` 或当前调度服务的本机端口。入口先把已通过验证的投递落盘，再返回 202。`GET http://127.0.0.1:8093/api/v1/ingress` 可查询待转发数、已到达位置、已转发位置和转发错误。后端不可用时，入口保留待转发事件，并按原投递 ID 重试。用 `--ingress-max-retries N` 设置每条事件首次投递后的最大重试次数（默认 3，设为 0 时仅投递一次）。每次发送前将次数落盘。失败事件延后再试，其他已到期的事件可先投递。次数用尽后保留正文并停止自动投递，状态中的 `exhausted` 表示这类事件数，已包含在 `pending` 中。

切换前先暂停旧版的新派工和 Review 发现，确认在途执行、待处理写入和工作区所有权，然后把入口置为 `hold` 并等待 `in_flight` 为空。停止 Elixir 后，用 `symphony SERVICE.md --port 8092 --state-dir ./python-state --drain-file ./pause-claims --json-log` 启动候选版。将入口转到 8092，核对启动日志、构建、原生回读、队列位置和待确认写入，再撤下暂停文件。旧 Review 日志的互斥锁由当前调度实例持有。

切换时将 `tracker.provider.ready_since` 设为本次接管的时间，使用带时区的 ISO 8601 值。旧标签按已有候选评论回读，接管时间之后的新标签才可直接确认普通 Issue 正文。

轮询仓库会记录合并扫描位置，补查两次轮询或重启期间完成的合并。首次接管时，如果事件入口未覆盖切换窗口，可在启用合并清理的轮询仓库设置 `tracker.provider.merge_cleanup_since`，填入切换窗口起点的带时区时间。未设置时，从第一次扫描开始记录。

回退前再次设置暂停文件并确认在途执行和写入有结果。入口处于 `hold` 且没有转发中的投递后，停止 Python，再以原状态目录启动 Elixir。核对旧版构建和监听恢复后，将入口转回旧端口并检查积压。为这两个进程分别保留各自的状态目录。

## 许可证

MIT
