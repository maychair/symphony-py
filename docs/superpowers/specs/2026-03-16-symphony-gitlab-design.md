# Symphony Python (GitLab) — Design Specification

## Overview

Symphony는 이슈 트래커(GitLab)에서 작업을 가져와 코딩 에이전트(Codex app-server)를 자동으로 실행하는 장기 실행 오케스트레이션 서비스이다. OpenAI Symphony 스펙을 기반으로 하되, Linear 대신 GitLab을 이슈 트래커로 사용한다.

**원본 스펙:** https://github.com/openai/symphony/blob/main/SPEC.md

## Key Decisions

| 항목 | 결정 |
|------|------|
| 이슈 트래커 | GitLab (REST API v4) |
| 상태 모델 | 라벨 기반 (`Todo`, `In Progress` 등) + `opened`/`closed` 안전장치 |
| 코딩 에이전트 | Codex app-server (스펙 그대로) |
| 구현 범위 | Core + HTTP 서버 (SSH Worker, gitlab_graphql 제외) |
| 비동기 런타임 | asyncio + FastAPI + httpx |
| 템플릿 엔진 | Jinja2 (strict undefined mode) |
| 코드 구조 | 접근 A — 단일 패키지, 레이어별 모듈 분리 |

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                      CLI (cli.py)                       │
├─────────────────────────────────────────────────────────┤
│  WorkflowLoader    ServiceConfig      structlog         │
│  (workflow.py)     (config.py)        (logging_.py)     │
├─────────────────────────────────────────────────────────┤
│                 Orchestrator (orchestrator.py)           │
│  poll loop / state machine / retry / reconciliation     │
├──────────────┬──────────────┬───────────────────────────┤
│ WorkspaceMgr │ AgentRunner  │  SymphonyServer           │
│ (workspace)  │ (agent.py)   │  (server.py + FastAPI)    │
├──────────────┼──────────────┼───────────────────────────┤
│              │ CodexSession │  GitLabClient             │
│              │ (subprocess) │  (tracker/gitlab.py)      │
└──────────────┴──────────────┴───────────────────────────┘
```

## 1. Domain Models (`models.py`)

Pydantic 모델로 스펙 Section 4의 엔터티를 정의한다.

### Issue

```python
class Issue(BaseModel):
    id: str                           # GitLab 이슈 글로벌 ID
    iid: int                          # GitLab 프로젝트 내 이슈 번호 (API 호출용)
    identifier: str                   # "{project_short}-#{iid}" (예: "myproject-#42")
    title: str
    description: str | None = None
    priority: int | None = None       # weight 또는 priority 라벨에서 추출
    state: str                        # 라벨 기반 상태 (아래 라벨 우선순위 규칙 참조)
    branch_name: str | None = None
    url: str | None = None
    labels: list[str] = []            # 소문자 정규화
    blocked_by: list[BlockerRef] = []
    created_at: datetime | None = None
    updated_at: datetime | None = None
```

### RunStatus (실행 시도 단계)

스펙 Section 7.2의 11개 단계를 enum으로 정의:

```python
class RunStatus(str, Enum):
    PREPARING_WORKSPACE = "preparing_workspace"
    BUILDING_PROMPT = "building_prompt"
    LAUNCHING_AGENT = "launching_agent"
    INITIALIZING_SESSION = "initializing_session"
    STREAMING_TURN = "streaming_turn"
    FINISHING = "finishing"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    STALLED = "stalled"
    CANCELED_BY_RECONCILIATION = "canceled_by_reconciliation"
```

### LiveSession (전체 필드)

```python
class LiveSession(BaseModel):
    session_id: str                   # "<thread_id>-<turn_id>"
    thread_id: str
    turn_id: str
    codex_app_server_pid: str | None = None
    last_codex_event: str | None = None
    last_codex_timestamp: datetime | None = None
    last_codex_message: str | None = None
    codex_input_tokens: int = 0
    codex_output_tokens: int = 0
    codex_total_tokens: int = 0
    last_reported_input_tokens: int = 0
    last_reported_output_tokens: int = 0
    last_reported_total_tokens: int = 0
    turn_count: int = 0               # 현재 worker 수명 내 시작된 턴 수
```

### 기타 모델

- **BlockerRef**: id, identifier, state (모두 optional)
- **WorkflowDefinition**: config (dict), prompt_template (str)
- **Workspace**: path, workspace_key, created_now
- **RunAttempt**: issue_id, identifier, attempt (`int | None`, 첫 실행 시 `None`), workspace_path, started_at, status (RunStatus), error
- **RetryEntry**: issue_id, identifier, attempt (1-based), due_at_ms, timer_handle, error
- **OrchestratorState**: mutable 클래스 (Pydantic 아님) — poll_interval_ms, max_concurrent_agents, running, claimed, retry_attempts, completed, codex_totals, codex_rate_limits

### GitLab 특화 정규화

- `Issue.id`: `str(글로벌 ID)` — 내부 맵 키 및 트래커 조회용
- `Issue.iid`: 프로젝트 내 이슈 번호 — GitLab REST API 호출 시 사용 (`GET /projects/:id/issues/:iid`)
- `Issue.identifier`: `"{project_short}-#{iid}"` — 로그, 워크스페이스 이름
- `Workspace Key`: identifier에서 `[A-Za-z0-9._-]` 외 문자를 `_`로 치환

### 라벨 기반 상태 결정 규칙

`Issue.state` 결정 시 다음 우선순위를 적용:

1. GitLab 이슈가 `closed` 상태이면 → 라벨 무관하게 `"Closed"` (terminal)
2. 이슈 라벨 중 `terminal_states`에 매칭되는 라벨이 있으면 → 해당 라벨 (terminal이 active보다 우선)
3. 이슈 라벨 중 `active_states`에 매칭되는 라벨이 있으면 → 해당 라벨
4. 위 어디에도 해당 않으면 → `"Unknown"` (dispatch 불가)

**라벨 비교:** `active_states`/`terminal_states` 설정값은 GitLab API 쿼리 시 원래 대소문자 그대로 사용 (GitLab API는 대소문자 구분). 내부 상태 비교(dispatch 판단, per-state 동시성 등)는 양쪽 모두 lowercase 정규화 후 비교.

## 2. Workflow Loader (`workflow.py`)

### 파싱 규칙

- `---`로 시작하면 다음 `---`까지 YAML front matter
- 나머지는 prompt_template (trimmed)
- front matter 없으면 빈 config + 전체가 prompt
- YAML이 map이 아니면 `workflow_front_matter_not_a_map` 에러

### 파일 감시

- `watchfiles`로 WORKFLOW.md 변경 감시
- 변경 시 재로드: 성공하면 적용, 실패하면 last known good 유지 + 에러 로깅
- 콜백으로 오케스트레이터에 통지 → polling 주기, 동시성 제한 등 즉시 반영

### 에러 타입

- `missing_workflow_file`
- `workflow_parse_error`
- `workflow_front_matter_not_a_map`
- `template_parse_error`
- `template_render_error`

## 3. Configuration Layer (`config.py`)

### ServiceConfig 구조

```python
ServiceConfig
├── TrackerConfig
│   ├── kind: str = "gitlab"
│   ├── endpoint: str = "https://gitlab.com"
│   ├── api_key: str              # $GITLAB_API_TOKEN 지원
│   ├── project_slug: str         # "group/project"
│   ├── active_states: list[str] = ["Todo", "In Progress"]
│   └── terminal_states: list[str] = ["Done", "Closed", "Cancelled"]
├── PollingConfig
│   └── interval_ms: int = 30000
├── WorkspaceConfig
│   └── root: Path                # 기본: <tempdir>/symphony_workspaces
├── HooksConfig
│   ├── after_create: str | None
│   ├── before_run: str | None
│   ├── after_run: str | None
│   ├── before_remove: str | None
│   └── timeout_ms: int = 60000
├── AgentConfig
│   ├── max_concurrent_agents: int = 10
│   ├── max_turns: int = 20
│   ├── max_retry_backoff_ms: int = 300000
│   └── max_concurrent_agents_by_state: dict[str, int] = {}
├── CodexConfig
│   ├── command: str = "codex app-server"
│   ├── approval_policy: str = "auto-edit"
│   ├── thread_sandbox: str = "stateful"
│   ├── turn_sandbox_policy: str = "permissive"
│   ├── turn_timeout_ms: int = 3600000
│   ├── read_timeout_ms: int = 5000
│   └── stall_timeout_ms: int = 300000
└── ServerConfig
    └── port: int | None = None
```

### 값 해석

- `$VAR_NAME` → `os.environ` 해석 (빈 문자열이면 missing 취급)
- `~` → `Path.expanduser()`
- 알 수 없는 키는 무시 (forward compatibility)

### Dispatch Preflight 검증

- `tracker.kind`가 `"gitlab"`인지
- `tracker.api_key`가 해석 후 존재하는지
- `tracker.project_slug`가 비어있지 않은지
- `codex.command`가 비어있지 않은지

## 4. GitLab Tracker Client (`tracker/`)

### 추상 인터페이스 (`base.py`)

```python
class TrackerClient(ABC):
    async def fetch_candidate_issues() -> list[Issue]
    async def fetch_issue_states_by_ids(issue_ids) -> list[Issue]
    async def fetch_issues_by_states(state_names) -> list[Issue]
```

### GitLab 구현 (`gitlab.py`)

**API 전략:**
- 엔드포인트: `{endpoint}/api/v4/projects/{url_encoded_project_slug}/issues`
- 인증: `Private-Token` 헤더
- 페이지네이션: offset 방식, 페이지 크기 50
- 네트워크 타임아웃: 30초

**후보 이슈 조회 (`fetch_candidate_issues`):**
1. `state=opened` 필터로 열린 이슈만
2. 각 active_state 라벨별 별도 요청 (GitLab `labels` 파라미터는 AND 조건이므로)
3. issue id 기준 중복 제거
4. 페이지네이션으로 전체 수집

**이슈 상태 조회 (`fetch_issue_states_by_ids`):**
- `GET /projects/:id/issues?iids[]=1&iids[]=2&...` 배치 조회 (N+1 방지)
- 한 번의 요청으로 여러 이슈 상태를 효율적으로 조회

**정규화 규칙:**
- `labels` → 소문자
- `priority` → weight 필드 또는 priority 라벨에서 추출 (없으면 None)
- `blocked_by` → Todo 상태 이슈에 한해 `/issues/:iid/links`에서 `is_blocked_by` 관계 조회 (lazy fetch)
- `created_at`/`updated_at` → ISO-8601 파싱

**페이지네이션 실패 처리:**
- 페이지네이션 도중 네트워크 에러 시 부분 결과 폐기, 전체 fetch 실패로 처리
- 오케스트레이터가 다음 tick에서 재시도

**GitLab API Rate Limit:**
- 인증 사용자 기본 300 req/min. poll interval 30초, active_state 2개 기준 충분하나, active_states가 많아지면 요청량 선형 증가에 주의

### Linear vs GitLab 매핑

| 항목 | Linear | GitLab |
|------|--------|--------|
| 상태 모델 | 빌트인 워크플로우 상태 | 라벨 기반 |
| API | GraphQL | REST v4 |
| 프로젝트 식별 | `slugId` | URL-encoded 프로젝트 경로 |
| 이슈 ID | 글로벌 UUID | 글로벌 ID (IID는 identifier용) |
| 블로커 | 네이티브 relation | issue links API |
| 인증 | Bearer token | Private-Token 헤더 |

### 에러 매핑

- `unsupported_tracker_kind`, `missing_tracker_api_key`, `missing_tracker_project_slug`
- `gitlab_api_request` (네트워크), `gitlab_api_status` (비-2xx), `gitlab_unknown_payload`

## 5. Orchestrator (`orchestrator.py`)

단일 권한(single authority)으로 모든 스케줄링 상태를 소유. 모든 상태 변경은 asyncio 이벤트 루프에서 직렬화 — 락 불필요.

### 이슈 오케스트레이션 상태

1. **Unclaimed** — 실행 중 아님, 재시도 없음
2. **Claimed** — 예약됨 (Running 또는 RetryQueued)
3. **Running** — worker 태스크 존재, running 맵에 등록
4. **RetryQueued** — worker 없음, 재시도 타이머 존재
5. **Released** — claim 해제됨

### 폴 틱 (매 polling.interval_ms)

1. `reconcile_running_issues()`
2. `validate_dispatch_config()` — 실패 시 dispatch 스킵
3. `tracker.fetch_candidate_issues()`
4. `sort_for_dispatch()` — priority ASC → created_at ASC → identifier ASC
5. 슬롯 남는 동안 `dispatch_issue()`

### 후보 선별 조건

모두 충족 시 dispatch:
- id, identifier, title, state 존재
- state ∈ active_states ∧ state ∉ terminal_states
- issue_id ∉ running ∧ issue_id ∉ claimed
- 글로벌 동시성 슬롯 가용
- per-state 동시성 슬롯 가용
- Todo 상태 + 비-terminal blocker → dispatch 불가

### 동시성 제어

- 글로벌: `max(max_concurrent_agents - len(running), 0)`
- per-state: `max_concurrent_agents_by_state[state.lower()]` (설정 시)

### 재시도 및 백오프

- 정상 종료 후 continuation retry: 1000ms 고정
- 실패 시: `min(10000 * 2^(attempt-1), max_retry_backoff_ms)`
- 기존 타이머 취소 후 새 RetryEntry 생성
- `asyncio.get_event_loop().call_later()`로 타이머 등록

### 조정 (Reconciliation)

**Part A — 스톨 감지:**
- elapsed = now - (last_codex_timestamp or started_at)
- elapsed > stall_timeout_ms → worker kill + retry
- stall_timeout_ms ≤ 0 → 스킵

**Part B — 트래커 상태 갱신:**
- terminal → worker 종료 + workspace 정리
- active → running entry 스냅샷 갱신
- 그 외 → worker 종료 (workspace 유지)
- 조회 실패 → 현 상태 유지

### Startup Terminal Workspace Cleanup

서비스 시작 시 terminal_states 라벨 이슈의 워크스페이스 삭제. 실패 시 경고 후 계속.

### 런타임 스냅샷

`snapshot()` 메서드로 running, retrying, codex_totals, rate_limits 반환 — HTTP API에서 사용.

## 5a. Workspace Manager (`workspace.py`)

스펙 Section 9의 워크스페이스 수명주기를 관리한다.

### 워크스페이스 생성/재사용 알고리즘

1. `sanitize_key(identifier)` → workspace_key (`[A-Za-z0-9._-]` 외 `_`로 치환)
2. `workspace_root / workspace_key` → workspace_path 계산
3. 경로 안전 검증: 양쪽 절대 경로로 정규화 후 `workspace_path`가 `workspace_root` prefix를 가지는지 확인. 위반 시 `ValueError`.
4. 디렉토리 존재 여부:
   - 새로 생성 → `created_now=True`
   - 이미 존재 → `created_now=False`
   - 경로에 파일이 존재 (디렉토리 아님) → 삭제 후 생성, `created_now=True`
5. `created_now=True`이고 `after_create` 훅이 설정됨 → 훅 실행. 실패 시 디렉토리 삭제 후 에러 반환.
6. `Workspace(path, workspace_key, created_now)` 반환

### 훅 실행 엔진

모든 훅은 다음 계약으로 실행:
- `asyncio.create_subprocess_exec("bash", "-lc", script, cwd=workspace_path)`
- `hooks.timeout_ms` (기본 60000ms) 내 완료 대기
- 타임아웃 시 SIGTERM → 5초 후 SIGKILL
- 시작, 완료, 실패, 타임아웃 모두 구조화 로깅
- 훅 stdout/stderr는 로그에 truncate하여 기록 (최대 4KB)

### 훅 실행 시맨틱

| 훅 | 실행 시점 | 실패 시 |
|---|---------|--------|
| `after_create` | 새 워크스페이스 생성 직후 (`created_now=True`일 때만) | fatal — 생성 중단, 디렉토리 삭제 |
| `before_run` | 매 에이전트 시도 전 | fatal — 현재 시도 중단 |
| `after_run` | 매 에이전트 시도 후 (성공/실패/타임아웃/취소 무관) | 로그 후 무시 |
| `before_remove` | 워크스페이스 삭제 전 (디렉토리 존재 시) | 로그 후 무시, 삭제 진행 |

### 정리 (cleanup)

1. `sanitize_key` → workspace_path 계산
2. 디렉토리 존재 시 `before_remove` 훅 실행 (실패 무시)
3. `shutil.rmtree`로 삭제

## 6. Agent Runner (`agent.py`)

### 서브프로세스 실행

Codex app-server는 다음과 같이 실행:
```python
asyncio.create_subprocess_exec(
    "bash", "-lc", config.codex.command,
    stdin=asyncio.subprocess.PIPE,
    stdout=asyncio.subprocess.PIPE,
    stderr=asyncio.subprocess.PIPE,
    cwd=str(workspace_path)
)
```
- `bash -lc`로 로그인 셸 프로파일을 소싱하여 PATH 설정 보장
- stdin/stdout/stderr 모두 파이프로 연결
- cwd는 per-issue workspace path (안전 검증 통과 후)

### Worker 시도 흐름

1. before_run 훅 실행 → 실패 시 중단
2. Codex app-server 서브프로세스 시작
3. 세션 핸드셰이크
4. max_turns까지 turn 루프:
   - 첫 턴: 전체 렌더링된 프롬프트
   - 이후: continuation guidance (동일 `thread_id` 재사용, 프로세스 유지)
   - 턴 스트리밍 + 이벤트 콜백
   - 턴 실패 → 세션 종료 + after_run 훅 + 에러 반환
   - 트래커에서 이슈 상태 재확인 → active 아니면 루프 종료
5. 세션 종료 (프로세스 SIGTERM → 5초 후 SIGKILL) + after_run 훅 (best-effort)

**중요:** 한 worker 실행 내의 모든 continuation turn은 동일한 `thread_id`를 재사용하며 app-server 프로세스는 worker 실행이 끝날 때까지 살아있다. 프로세스가 핸드셰이크 도중 종료되면 즉시 에러로 처리.

### Codex Session 핸드셰이크 (JSON-RPC 메시지)

순서대로 stdin에 전송 (각 메시지는 JSON + newline):

```json
{"id":1,"method":"initialize","params":{"clientInfo":{"name":"symphony","version":"1.0"},"capabilities":{}}}
```
→ `read_timeout_ms` 내 응답 대기. 응답 없거나 프로세스 종료 → `response_timeout` 에러.

```json
{"method":"initialized","params":{}}
```

```json
{"id":2,"method":"thread/start","params":{"approvalPolicy":"<codex.approval_policy>","sandbox":"<codex.thread_sandbox>","cwd":"<absolute_workspace_path>"}}
```
→ `result.thread.id`에서 `thread_id` 추출.

```json
{"id":3,"method":"turn/start","params":{"threadId":"<thread_id>","input":[{"type":"text","text":"<rendered_prompt>"}],"cwd":"<absolute_workspace_path>","title":"<identifier>: <title>","approvalPolicy":"<codex.approval_policy>","sandboxPolicy":{"type":"<codex.turn_sandbox_policy>"}}}
```
→ `result.turn.id`에서 `turn_id` 추출. `session_id = "<thread_id>-<turn_id>"`

### 런타임 이벤트 (오케스트레이터로 전달)

app-server 클라이언트가 오케스트레이터 콜백으로 전달하는 구조화 이벤트:

| 이벤트 | 설명 |
|--------|------|
| `session_started` | 핸드셰이크 완료, session_id 확정 |
| `startup_failed` | 핸드셰이크 실패 |
| `turn_completed` | 턴 정상 완료 |
| `turn_failed` | 턴 실패 |
| `turn_cancelled` | 턴 취소 |
| `turn_ended_with_error` | 턴 에러로 종료 |
| `turn_input_required` | 사용자 입력 요청 (hard fail) |
| `approval_auto_approved` | 자동 승인 처리 |
| `unsupported_tool_call` | 미지원 도구 호출 (실패 응답 후 계속) |
| `notification` | 에이전트 알림 메시지 |
| `other_message` | 기타 프로토콜 메시지 |
| `malformed` | JSON 파싱 실패 (로그 후 스킵) |

각 이벤트에 포함: `event`, `timestamp` (UTC), `codex_app_server_pid`, optional `usage` (토큰).

### 스트리밍 턴 처리

- stdout에서 라인별 JSON 파싱 (stderr는 진단 로깅만, 프로토콜 파싱 시도 안 함)
- 부분 라인 버퍼링 (줄바꿈까지), 최대 라인 10MB
- JSON 파싱 실패 → `malformed` 이벤트 발행, 해당 라인 스킵 (턴 실패 아님)
- 종료 조건: `turn/completed` → 성공, `turn/failed`/`turn/cancelled` → 실패, `turn_timeout_ms` 초과 → 타임아웃, 프로세스 종료 → 실패
- 승인 요청 → `{"id":"<approval-id>","result":{"approved":true}}` 자동 응답
- user input 요청 → 즉시 실패 (hard fail)
- 미지원 tool call → `{"id":"<tool-call-id>","result":{"success":false,"error":"unsupported_tool_call"}}` 후 세션 계속

### 토큰 계정 (Token Accounting)

오케스트레이터의 토큰 집계 규칙:
- `thread/tokenUsage/updated` 등 **절대 누적값** 우선 사용 (`total_token_usage` 필드)
- `last_token_usage` 같은 **델타 값**은 무시
- 절대값 수신 시: `delta = received - last_reported` 계산, 음수이면 무시 (double-counting 방지)
- 집계: `codex_totals.input_tokens += delta_input`, 등
- `seconds_running`: 종료 세션 런타임 누적 합 + 활성 세션 `now - started_at` (스냅샷 시점에 계산)
- rate-limit: 가장 최근 수신된 rate-limit 페이로드를 `codex_rate_limits`에 저장

### 프롬프트 구성

- turn 1: Jinja2 strict mode로 `prompt_template` 렌더링 (변수: `issue`, `attempt`)
- turn > 1: continuation guidance만 전송 (원본 프롬프트 재전송 안 함): `"Continue working on {issue.identifier}. Turn {turn}/{max_turns}."`

### 에러 매핑

`codex_not_found`, `invalid_workspace_cwd`, `response_timeout`, `turn_timeout`, `port_exit`, `turn_failed`, `turn_cancelled`, `turn_input_required`

## 7. HTTP Server (`server.py`)

FastAPI 기반 선택적 HTTP 서버. 127.0.0.1 바인드 기본값.

### 활성화 조건

- CLI `--port` → 최우선
- `server.port` (front matter) → CLI 없을 때
- 둘 다 없으면 비활성화
- `port=0` → ephemeral 포트

### 엔드포인트

| 메서드 | 경로 | 설명 |
|--------|------|------|
| GET | `/` | HTML 대시보드 (서버 렌더링) |
| GET | `/api/v1/state` | 전체 시스템 상태 JSON |
| GET | `/api/v1/{issue_identifier}` | 이슈별 상세 (404 if unknown) |
| POST | `/api/v1/refresh` | 즉시 poll+reconcile 트리거 (202) |

### 응답 모델

- **StateResponse**: generated_at, counts, running[], retrying[], codex_totals, rate_limits
- **IssueDetailResponse**: issue 정보, workspace, attempts, running session, retry, recent_events, last_error
- **에러**: `{"error": {"code": "...", "message": "..."}}`, 미지원 메서드 → 405

### 대시보드

- Jinja2 HTML 템플릿 (`templates/dashboard.html`)
- `/api/v1/state`를 JS polling으로 자동 갱신
- 활성 세션, 재시도 큐, 토큰 소비, 런타임 합계 표시

## 8. Logging & CLI

### 구조화 로깅 (`logging_.py`)

- **structlog** 기반
- JSON 포맷 (운영) 또는 컬러 콘솔 (개발)
- 기본 싱크: stderr
- 컨텍스트 필드: issue_id, issue_identifier (이슈 로그), session_id (세션 로그)
- 안정적 key=value 포맷, 액션 결과 포함

### CLI (`cli.py`)

```
usage: symphony [WORKFLOW_PATH] [--port PORT]
```

- `WORKFLOW_PATH`: 위치 인자 (기본: `./WORKFLOW.md`), 없으면 에러 종료
- `--port`: HTTP 서버 포트 (server.port보다 우선)

**실행 흐름:**
1. 워크플로우 로드 + 검증
2. ServiceConfig, GitLabClient, WorkspaceManager, Orchestrator 초기화
3. `asyncio.run()` — 오케스트레이터 + 서버 + 파일 감시 동시 실행
4. SIGINT/SIGTERM → graceful shutdown

**Graceful Shutdown 절차:**
1. SIGINT 또는 SIGTERM 수신
2. 새 dispatch 중단 (폴 루프 정지)
3. 모든 재시도 타이머 취소
4. 실행 중인 worker에 취소 요청 → 각 worker의 Codex 프로세스에 SIGTERM
5. 최대 30초 대기 (worker들의 정리 완료 대기)
6. 타임아웃 시 남은 프로세스에 SIGKILL
7. HTTP 서버 연결 drain (uvicorn graceful shutdown)
8. httpx 클라이언트 종료
9. 워크스페이스는 삭제하지 않음 (재시작 후 재사용 가능)
10. 로그 플러시 후 종료

**종료 코드:** 0 (정상), 1 (스타트업 실패 또는 비정상 종료)

## 9. Project Structure

```
symphony-py/
├── pyproject.toml
├── symphony/
│   ├── __init__.py
│   ├── models.py           # Pydantic 도메인 모델
│   ├── workflow.py          # WORKFLOW.md 로더 + 파일 감시
│   ├── config.py            # 타입 설정 레이어
│   ├── tracker/
│   │   ├── __init__.py
│   │   ├── base.py          # 추상 TrackerClient
│   │   └── gitlab.py        # GitLab REST API 어댑터
│   ├── orchestrator.py      # 폴링, 상태 머신, 재시도, 조정
│   ├── workspace.py         # 워크스페이스 생성/정리/훅
│   ├── agent.py             # Codex app-server 클라이언트
│   ├── server.py            # FastAPI HTTP 서버
│   ├── logging_.py          # structlog 설정
│   ├── cli.py               # CLI 진입점
│   └── templates/
│       └── dashboard.html
└── tests/
    ├── test_workflow.py
    ├── test_config.py
    ├── test_tracker.py
    ├── test_orchestrator.py
    ├── test_workspace.py
    ├── test_agent.py
    └── test_server.py
```

## 10. Dependencies

```toml
[project]
name = "symphony"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = [
    "fastapi>=0.115",
    "uvicorn>=0.34",
    "httpx>=0.28",
    "pydantic>=2.10",
    "jinja2>=3.1",
    "structlog>=24.0",
    "watchfiles>=1.0",
    "pyyaml>=6.0",
]

[project.scripts]
symphony = "symphony.cli:main"
```

## 11. Security & Operational Safety

- **워크스페이스 경로**: 반드시 workspace root 내부 (절대 경로 prefix 검증)
- **에이전트 cwd**: 반드시 per-issue workspace path
- **디렉토리 이름**: sanitized identifier만 허용
- **비밀 처리**: `$VAR` 간접 참조, 토큰/시크릿 로깅 금지
- **훅 스크립트**: 신뢰된 설정으로 취급, 타임아웃 필수, 출력 truncate
- **승인 정책**: auto-approve (high-trust), user-input → hard fail

## 12. Out of Scope

- SSH Worker 확장 (Appendix A)
- `gitlab_graphql` 클라이언트 사이드 도구 확장
- 퍼시스턴트 재시도 큐 (인메모리만)
- 멀티 테넌트 / 웹 UI
- 트래커 쓰기 API (에이전트 도구로 처리)
