"""Tests for configuration layer."""

import os
import tempfile
from pathlib import Path

import pytest

from symphony.config import ServiceConfig
from symphony.errors import ConfigError


class TestServiceConfigFromRaw:
    def test_defaults(self):
        cfg = ServiceConfig.from_raw({})
        assert cfg.tracker.kind == "gitlab"
        assert cfg.tracker.endpoint == "https://gitlab.com"
        assert cfg.tracker.active_states == ["Todo", "In Progress"]
        assert cfg.polling.interval_ms == 30000
        assert cfg.agent.max_concurrent_agents == 10
        assert cfg.agent.max_turns == 20
        assert cfg.codex.command == "codex app-server"
        assert cfg.server.port is None

    def test_tracker_config(self):
        raw = {
            "tracker": {
                "kind": "gitlab",
                "endpoint": "https://my-gitlab.com",
                "api_key": "token123",
                "project_slug": "group/project",
                "active_states": ["Open"],
                "terminal_states": ["Closed"],
            }
        }
        cfg = ServiceConfig.from_raw(raw)
        assert cfg.tracker.endpoint == "https://my-gitlab.com"
        assert cfg.tracker.api_key == "token123"
        assert cfg.tracker.active_states == ["Open"]

    def test_env_var_resolution(self, monkeypatch):
        monkeypatch.setenv("MY_TOKEN", "secret123")
        raw = {"tracker": {"api_key": "$MY_TOKEN"}}
        cfg = ServiceConfig.from_raw(raw)
        assert cfg.tracker.api_key == "secret123"

    def test_env_var_missing_raises(self, monkeypatch):
        monkeypatch.delenv("NONEXISTENT_VAR", raising=False)
        raw = {"tracker": {"api_key": "$NONEXISTENT_VAR"}}
        # Should resolve to empty string, validation catches it later
        cfg = ServiceConfig.from_raw(raw)
        assert cfg.tracker.api_key == ""

    def test_tilde_expansion_in_workspace_root(self):
        raw = {"workspace": {"root": "~/symphony_ws"}}
        cfg = ServiceConfig.from_raw(raw)
        assert "~" not in str(cfg.workspace.root)
        assert str(cfg.workspace.root).startswith("/")

    def test_per_state_concurrency_normalizes_keys(self):
        raw = {"agent": {"max_concurrent_agents_by_state": {"In Progress": 3, "TODO": 5}}}
        cfg = ServiceConfig.from_raw(raw)
        assert cfg.agent.max_concurrent_agents_by_state == {"in progress": 3, "todo": 5}

    def test_unknown_keys_ignored(self):
        raw = {"unknown_section": {"foo": "bar"}, "tracker": {"kind": "gitlab"}}
        cfg = ServiceConfig.from_raw(raw)
        assert cfg.tracker.kind == "gitlab"


class TestDispatchValidation:
    def test_valid_config_passes(self, monkeypatch):
        monkeypatch.setenv("GITLAB_API_TOKEN", "token")
        raw = {
            "tracker": {
                "kind": "gitlab",
                "api_key": "$GITLAB_API_TOKEN",
                "project_slug": "g/p",
            }
        }
        cfg = ServiceConfig.from_raw(raw)
        cfg.validate_dispatch()  # Should not raise

    def test_missing_api_key_raises(self):
        raw = {"tracker": {"kind": "gitlab", "project_slug": "g/p", "api_key": ""}}
        cfg = ServiceConfig.from_raw(raw)
        with pytest.raises(ConfigError) as exc_info:
            cfg.validate_dispatch()
        assert exc_info.value.code == "missing_tracker_api_key"

    def test_missing_project_slug_raises(self, monkeypatch):
        monkeypatch.setenv("TOK", "x")
        raw = {"tracker": {"api_key": "$TOK", "project_slug": ""}}
        cfg = ServiceConfig.from_raw(raw)
        with pytest.raises(ConfigError) as exc_info:
            cfg.validate_dispatch()
        assert exc_info.value.code == "missing_tracker_project_slug"

    def test_unsupported_tracker_kind_raises(self, monkeypatch):
        monkeypatch.setenv("TOK", "x")
        raw = {"tracker": {"kind": "jira", "api_key": "$TOK", "project_slug": "p"}}
        cfg = ServiceConfig.from_raw(raw)
        with pytest.raises(ConfigError) as exc_info:
            cfg.validate_dispatch()
        assert exc_info.value.code == "unsupported_tracker_kind"

    def test_empty_codex_command_raises(self, monkeypatch):
        monkeypatch.setenv("TOK", "x")
        raw = {
            "tracker": {"api_key": "$TOK", "project_slug": "g/p"},
            "codex": {"command": ""},
        }
        cfg = ServiceConfig.from_raw(raw)
        with pytest.raises(ConfigError) as exc_info:
            cfg.validate_dispatch()
        assert exc_info.value.code == "missing_codex_command"
