# Symphony

Symphony는 이슈, 코드 리뷰 요청, 로컬 파일의 변경을 받아 작업을 실행하는 서비스입니다. 각 플랫폼이 원본을 다시 읽어 이벤트를 전달하면 공통 상태 머신이 다음 단계와 콜백을 결정합니다. SQLite에 작업 버전과 콜백을 함께 기록하고 실행 또는 게시 결과를 원본에서 확인합니다.

## 설치

Python 3.12 이상이 필요합니다.

```bash
uv sync --locked
```

## 로컬에서 시작하기

```bash
cp -R examples/local /tmp/symphony-example
uv run symphony /tmp/symphony-example/WORKFLOW.md --preflight --issue example-summary
uv run symphony /tmp/symphony-example/WORKFLOW.md --port 8080
```

[예제 작업](examples/local/tasks/summary.yaml)의 `ready`를 `true`로 저장하면 담당자와 합의 버전을 확인한 뒤 작업이 시작됩니다. 기본 실행기는 `codex app-server`를 사용합니다. 작업 파일의 `id`는 이름을 바꾸어 저장해도 유지합니다. 상태, 질문, 게시 결과와 영수증은 같은 디렉터리의 `.symphony-output/`에서 확인할 수 있습니다.

`agreement`를 수정하면 `authorization.agreement`도 새 합의의 SHA-256으로 갱신해야 합니다. 해시는 키를 정렬하고 공백 없이 직렬화한 UTF-8 JSON으로 계산합니다. 질문에 답할 때는 `replies`에 고유한 `id`, 시간대가 포함된 `at`, 질문의 `question` ID, 현재 `contract` 참조 및 `body`를 기록합니다. 합의의 `close_on_conclusion`은 검증된 업무 결론 후 원본 작업을 닫는 권한입니다.

## 저장소 연동

`WORKFLOW.md`의 YAML 헤더는 소스, 실행 설정, 작업 공간을 정의합니다. 본문은 `{{ issue.identifier }}`, `{{ issue.title }}`, `{{ issue.description }}`과 `attempt`를 사용하는 Jinja 템플릿입니다. 여러 저장소는 서비스 파일의 `repositories`에 `id`와 `workflow`를 지정합니다.

| 소스 | 입력과 권한 |
|---|---|
| GitLab | `tracker.kind: gitlab`, `tracker.provider.project_path`, `repository_id`, `api_url`. 저장소에 바인딩된 계정으로 보호된 `~/.local/bin/glab`을 실행합니다. |
| GitHub | `tracker.kind: github`, `tracker.provider.repo`, `repository_id`. 원본 읽기와 쓰기는 해당 호스트의 `gh` 계정을 사용합니다. |
| 로컬 | `tracker.kind: local`, `tracker.directory`, `tracker.assignee`. 디렉터리와 작업 파일 소유자를 확인합니다. |
| Linear, Jira, Asana, memory | 해당 소스의 고유 ID와 상태로 폴링합니다. 버전이 있는 저장소 이슈 계약과 MR/PR 리뷰에는 그 기능을 제공하는 저장소 플랫폼을 사용합니다. |

`provider.task_workflow: true`인 저장소에서 단일 담당자, 유형 라벨, 확인된 계약 및 `symphony:ready`가 실행을 결정합니다. `symphony:todo`는 보드에 작업을 표시합니다. 자동 리뷰는 `provider.review_lane.enabled`와 원본 reviewer 지정을 사용합니다. 최종 댓글 끝의 `symphony-review` 표식으로 이미 전달된 리뷰를 확인합니다.

이벤트 모드는 `provider.event_driven`과 인스턴스별 `webhook_secret`을 설정합니다. GitLab은 `POST /api/v1/webhooks/gitlab`, GitHub는 `POST /api/v1/webhooks/github`로 전달합니다. 비밀 값은 서비스 환경에서 참조할 수 있습니다. 경로와 ID가 일치하면 이벤트를 저장하고 원본 객체를 다시 읽습니다.

## 실행 및 관찰

```bash
symphony ./SERVICE.md --preflight
symphony ./WORKFLOW.md --preflight --issue 42
symphony ./SERVICE.md --state-dir ./service-state --port 8080 --json-log
```

`--shadow`는 별도의 읽기 전용 비교 저널을 사용합니다. `--drain-file PATH`는 해당 파일이 있는 동안 새 실행과 콜백 발송을 멈추고 이벤트를 계속 저장합니다. 운영 중인 서비스를 넘겨받을 때는 먼저 기존 소유자의 원본 실행이 멈췄는지와 불확실한 게시 영수증을 확인합니다.

| 메서드 | 경로 | 설명 |
|---|---|---|
| GET | `/`, `/runtime` | 작업 보드와 실행 상태 |
| GET | `/api/v1/state?repository=ID` | 빌드, 저장소, 큐, 실행량 |
| GET | `/api/v1/{issue_identifier}` | 개별 시도와 이력 |
| POST | `/api/v1/refresh?repository=ID` | 해당 소스 새로 고침 |
| GET | `/api/v1/taskboard` | 플랫폼 원본 링크와 사람이 할 다음 작업 |

플랫폼 계약, 작업 단계 및 마이그레이션 절차는 [설계 문서](docs/superpowers/specs/2026-11-26-task-lifecycle-and-platforms.md)와 [검증 계획](docs/superpowers/plans/2026-11-26-task-platform-migration-plan.md)에 있습니다.

## 개발

```bash
uv sync --locked --group dev
uv run --locked pytest tests/ -q
uv build
```

## 라이선스

MIT
