"""Tests for agent runner."""

import asyncio
import json

import pytest

from symphony.agent import AgentEvent, CodexSession, build_turn_prompt
from symphony.config import CodexConfig
from symphony.errors import AgentError
from symphony.models import Issue


@pytest.fixture
def sample_issue():
    return Issue(
        id="123", iid=42, identifier="proj-#42",
        title="Fix bug", state="Todo",
    )


class TestBuildTurnPrompt:
    def test_first_turn_renders_template(self, sample_issue):
        template = "Work on {{ issue.identifier }}: {{ issue.title }}"
        result = build_turn_prompt(template, sample_issue, attempt=None, turn=1, max_turns=20)
        assert result == "Work on proj-#42: Fix bug"

    def test_continuation_turn(self, sample_issue):
        template = "Work on {{ issue.identifier }}"
        result = build_turn_prompt(template, sample_issue, attempt=2, turn=3, max_turns=20)
        assert "Continue working on proj-#42" in result
        assert "Turn 3/20" in result

    def test_strict_mode_fails_on_unknown_var(self, sample_issue):
        template = "{{ unknown_variable }}"
        with pytest.raises(AgentError) as exc_info:
            build_turn_prompt(template, sample_issue, attempt=None, turn=1, max_turns=20)
        assert exc_info.value.code == "template_render_error"

    def test_attempt_available_in_template(self, sample_issue):
        template = "Attempt: {{ attempt }}"
        result = build_turn_prompt(template, sample_issue, attempt=3, turn=1, max_turns=20)
        assert result == "Attempt: 3"

    def test_attempt_none_in_template(self, sample_issue):
        template = "Attempt: {{ attempt }}"
        result = build_turn_prompt(template, sample_issue, attempt=None, turn=1, max_turns=20)
        assert result == "Attempt: None"


class TestAgentEventParsing:
    def test_parse_turn_completed(self):
        line = json.dumps({"method": "turn/completed", "params": {}})
        event = AgentEvent.from_line(line)
        assert event.method == "turn/completed"

    def test_parse_malformed_json(self):
        event = AgentEvent.from_line("not json at all")
        assert event.method == "malformed"

    def test_parse_approval_request(self):
        line = json.dumps({"method": "item/approve", "id": "ap-1", "params": {"type": "command"}})
        event = AgentEvent.from_line(line)
        assert event.method == "item/approve"
        assert event.msg_id == "ap-1"
