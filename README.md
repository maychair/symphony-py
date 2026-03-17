# Symphony (GitLab)

GitLab 이슈를 자동으로 코딩 에이전트(Codex app-server)에 할당하여 처리하는 오케스트레이션 서비스.

[OpenAI Symphony 스펙](https://github.com/openai/symphony/blob/main/SPEC.md) 기반, Linear 대신 GitLab 라벨 기반 상태 모델 사용.

## 설치

[uv](https://docs.astral.sh/uv/)를 사용합니다:

```bash
uv sync
```

또는 pip으로도 설치 가능합니다:

```bash
pip install -e .
```

## 빠른 시작

### 1. GitLab API 토큰 설정

```bash
export GITLAB_API_TOKEN="glpat-xxxxxxxxxxxxxxxxxxxx"
```

GitLab > Settings > Access Tokens에서 `read_api` 스코프로 생성.

### 2. WORKFLOW.md 작성

프로젝트 루트에 `WORKFLOW.md` 파일을 생성합니다:

```markdown
---
tracker:
  kind: gitlab
  endpoint: https://gitlab.com          # self-hosted인 경우 변경
  api_key: $GITLAB_API_TOKEN
  project_slug: mygroup/myproject       # GitLab 프로젝트 경로
  active_states:
    - Todo
    - In Progress
  terminal_states:
    - Done
    - Closed
    - Cancelled

polling:
  interval_ms: 30000                    # 30초마다 이슈 확인

workspace:
  root: ~/symphony_workspaces

agent:
  max_concurrent_agents: 5
  max_turns: 20

codex:
  command: codex app-server

hooks:
  after_create: "git clone git@gitlab.com:mygroup/myproject.git ."
  before_run: "git pull origin main"
---
You are a coding agent working on {{ issue.identifier }}: {{ issue.title }}

## Task Description
{{ issue.description }}

## Instructions
- Read the issue carefully and implement the requested changes.
- Write tests for your changes.
- Commit your work with a clear message referencing {{ issue.identifier }}.
{% if attempt %}
This is retry attempt {{ attempt }}. Check previous work in the workspace.
{% endif %}
```

### 3. GitLab 이슈에 라벨 설정

GitLab 프로젝트에서 다음 라벨을 생성합니다:

- `Todo` — 에이전트가 작업을 시작할 이슈
- `In Progress` — 작업 중인 이슈
- `Done` — 완료된 이슈

### 4. 실행

```bash
symphony
```

또는 경로와 포트를 명시:

```bash
symphony ./WORKFLOW.md --port 8080
```

## CLI 사용법

```
usage: symphony [WORKFLOW_PATH] [--port PORT] [--json-log]

positional arguments:
  WORKFLOW_PATH    WORKFLOW.md 경로 (기본: ./WORKFLOW.md)

options:
  --port PORT      HTTP 대시보드/API 포트
  --json-log       JSON 로그 포맷 사용 (운영 환경용)
```

## 설정 레퍼런스

### tracker

| 키 | 기본값 | 설명 |
|---|--------|------|
| `kind` | `gitlab` | 트래커 종류 (현재 `gitlab`만 지원) |
| `endpoint` | `https://gitlab.com` | GitLab 인스턴스 URL |
| `api_key` | — | API 토큰 (`$VAR` 환경변수 참조 지원) |
| `project_slug` | — | 프로젝트 경로 (예: `mygroup/myproject`) |
| `active_states` | `["Todo", "In Progress"]` | 에이전트가 처리할 이슈 라벨 |
| `terminal_states` | `["Done", "Closed", "Cancelled"]` | 완료로 간주할 라벨 |

### polling

| 키 | 기본값 | 설명 |
|---|--------|------|
| `interval_ms` | `30000` | 폴링 간격 (밀리초) |

### workspace

| 키 | 기본값 | 설명 |
|---|--------|------|
| `root` | `<tempdir>/symphony_workspaces` | 워크스페이스 루트 경로 (`~` 확장 지원) |

### hooks

| 키 | 기본값 | 설명 |
|---|--------|------|
| `after_create` | `null` | 새 워크스페이스 생성 후 실행할 셸 스크립트 |
| `before_run` | `null` | 매 에이전트 실행 전 |
| `after_run` | `null` | 매 에이전트 실행 후 |
| `before_remove` | `null` | 워크스페이스 삭제 전 |
| `timeout_ms` | `60000` | 훅 타임아웃 (밀리초) |

### agent

| 키 | 기본값 | 설명 |
|---|--------|------|
| `max_concurrent_agents` | `10` | 동시 실행 에이전트 수 |
| `max_turns` | `20` | 이슈당 최대 턴 수 |
| `max_retry_backoff_ms` | `300000` | 재시도 최대 대기 시간 (5분) |
| `max_concurrent_agents_by_state` | `{}` | 상태별 동시성 제한 (예: `{"todo": 3}`) |

### codex

| 키 | 기본값 | 설명 |
|---|--------|------|
| `command` | `codex app-server` | 코딩 에이전트 실행 명령 |
| `approval_policy` | `auto-edit` | 승인 정책 |
| `turn_timeout_ms` | `3600000` | 턴 타임아웃 (1시간) |
| `stall_timeout_ms` | `300000` | 비활성 감지 타임아웃 (5분) |
| `read_timeout_ms` | `5000` | 핸드셰이크 응답 타임아웃 |

### server (선택)

| 키 | 기본값 | 설명 |
|---|--------|------|
| `port` | `null` | HTTP 서버 포트 (설정 시 활성화, CLI `--port`가 우선) |

## HTTP API

`--port`를 지정하면 HTTP 서버가 활성화됩니다.

| 메서드 | 경로 | 설명 |
|--------|------|------|
| GET | `/` | HTML 대시보드 |
| GET | `/api/v1/state` | 전체 시스템 상태 JSON |
| GET | `/api/v1/{issue_identifier}` | 이슈별 상세 정보 |
| POST | `/api/v1/refresh` | 즉시 폴링 트리거 |

### 예시: 상태 조회

```bash
curl http://localhost:8080/api/v1/state | python3 -m json.tool
```

```json
{
  "generated_at": "2026-03-16T12:00:00+00:00",
  "counts": { "running": 2, "retrying": 1 },
  "running": [...],
  "retrying": [...],
  "codex_totals": {
    "input_tokens": 5000,
    "output_tokens": 2400,
    "total_tokens": 7400,
    "seconds_running": 1834.2
  }
}
```

## GitLab 라벨 상태 모델

Symphony는 GitLab 이슈 라벨을 워크플로우 상태로 사용합니다.

**상태 결정 우선순위:**

1. GitLab 이슈가 `closed` → 라벨 무관하게 terminal
2. `terminal_states` 라벨이 있으면 → terminal (active보다 우선)
3. `active_states` 라벨이 있으면 → active (dispatch 대상)
4. 해당 없으면 → `Unknown` (무시)

**dispatch 조건:**
- `active_states` 라벨이 있는 `opened` 이슈
- 동시성 슬롯 가용
- `Todo` 상태인 경우: 모든 blocker가 terminal 상태여야 함

## 동작 흐름

```
[GitLab Issues]
     │
     ▼ (polling.interval_ms마다 조회)
[Orchestrator]
     │
     ├─ active_states 라벨 이슈 발견
     │
     ├─ 워크스페이스 생성 → after_create 훅
     │
     ├─ before_run 훅
     │
     ├─ Codex app-server 세션 시작
     │   ├─ 프롬프트 렌더링 (Jinja2)
     │   ├─ 턴 실행 (최대 max_turns)
     │   └─ 매 턴 후 이슈 상태 재확인
     │
     ├─ after_run 훅
     │
     └─ 정상 종료 → 1초 후 재확인
        실패 → 지수 백오프 재시도
```

## 개발

```bash
# 의존성 설치 (dev 그룹 포함)
uv sync

# 테스트 실행
uv run pytest tests/ -v

# 특정 모듈 테스트
uv run pytest tests/test_orchestrator.py -v
```

## 라이선스

MIT
