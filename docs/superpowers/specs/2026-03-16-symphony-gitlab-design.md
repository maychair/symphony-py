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
    identifier: str                   # "{project_short}-#{iid}" (예: "myproject-#42")
    title: str
    description: str | None = None
    priority: int | None = None       # weight 또는 priority 라벨에서 추출
    state: str                        # active_states/terminal_states 라벨 중 매칭
    branch_name: str | None = None
    url: str | None = None
    labels: list[str] = []            # 소문자 정규화
    blocked_by: list[BlockerRef] = []
    created_at: datetime | None = None
    updated_at: datetime | None = None
```

### 기타 모델

- **BlockerRef**: id, identifier, state (모두 optional)
- **WorkflowDefinition**: config (dict), prompt_template (str)
- **Workspace**: path, workspace_key, created_now
- **RunAttempt**: issue_id, identifier, attempt, workspace_path, started_at, status, error
- **LiveSession**: session_id (`<thread_id>-<turn_id>`), 토큰 카운터, 이벤트 추적
- **RetryEntry**: issue_id, identifier, attempt (1-based), due_at_ms, timer_handle, error
- **OrchestratorState**: mutable 클래스 (Pydantic 아님) — poll_interval_ms, max_concurrent_agents, running, claimed, retry_attempts, completed, codex_totals, codex_rate_limits

### GitLab 특화 정규화

- `Issue.id`: `str(글로벌 ID)` — 내부 맵 키 및 트래커 조회용
- `Issue.identifier`: `"{project_short}-#{iid}"` — 로그, 워크스페이스 이름
- `Issue.state`: active_states/terminal_states 라벨 중 첫 매칭. closed 이슈는 라벨 무관하게 terminal
- `Workspace Key`: identifier에서 `[A-Za-z0-9._-]` 외 문자를 `_`로 치환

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
- 각 이슈별 `GET /projects/:id/issues/:iid`
- `asyncio.gather`로 병렬 요청

**정규화 규칙:**
- `labels` → 소문자
- `priority` → weight 필드 또는 priority 라벨에서 추출 (없으면 None)
- `blocked_by` → `/issues/:iid/links`에서 `is_blocked_by` 관계 조회
- `created_at`/`updated_at` → ISO-8601 파싱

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

## 6. Agent Runner (`agent.py`)

### Worker 시도 흐름

1. before_run 훅 실행 → 실패 시 중단
2. Codex app-server 세션 시작 (핸드셰이크)
3. max_turns까지 turn 루프:
   - 첫 턴: 전체 렌더링된 프롬프트
   - 이후: continuation guidance
   - 턴 스트리밍 + 이벤트 콜백
   - 턴 실패 → 세션 종료 + after_run 훅 + 에러 반환
   - 트래커에서 이슈 상태 재확인 → active 아니면 루프 종료
4. 세션 종료 + after_run 훅 (best-effort)

### Codex Session 핸드셰이크

순서:
1. `initialize` → read_timeout_ms 내 응답 대기
2. `initialized` 알림
3. `thread/start` → thread_id 추출
4. `turn/start` → turn_id 추출

### 스트리밍 턴 처리

- stdout에서 라인별 JSON 파싱 (stderr는 진단 로깅만)
- 부분 라인 버퍼링, 최대 라인 10MB
- 종료 조건: turn/completed, turn/failed, turn/cancelled, 타임아웃, 프로세스 종료
- 승인 요청 → 자동 승인
- user input 요청 → 즉시 실패 (hard fail)
- 미지원 tool call → 실패 응답 후 세션 계속

### 프롬프트 구성

- turn 1: Jinja2 strict mode로 `prompt_template` 렌더링 (변수: `issue`, `attempt`)
- turn > 1: `"Continue working on {issue.identifier}. Turn {turn}/{max_turns}."`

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
