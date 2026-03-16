"""Tests for workspace manager."""

import asyncio

import pytest

from symphony.config import HooksConfig, WorkspaceConfig
from symphony.errors import WorkspaceError
from symphony.workspace import WorkspaceManager


class TestSanitizeKey:
    def test_alphanumeric_unchanged(self):
        assert WorkspaceManager.sanitize_key("proj-42") == "proj-42"

    def test_special_chars_replaced(self):
        assert WorkspaceManager.sanitize_key("proj-#42") == "proj-_42"

    def test_slash_replaced(self):
        assert WorkspaceManager.sanitize_key("group/proj-#7") == "group_proj-_7"

    def test_dots_and_underscores_preserved(self):
        assert WorkspaceManager.sanitize_key("a.b_c-d") == "a.b_c-d"


class TestCreateForIssue:
    @pytest.fixture
    def mgr(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig()
        return WorkspaceManager(config, hooks)

    @pytest.mark.asyncio
    async def test_creates_new_directory(self, mgr):
        ws = await mgr.create_for_issue("proj-#42")
        assert ws.created_now is True
        assert ws.path.is_dir()
        assert ws.workspace_key == "proj-_42"

    @pytest.mark.asyncio
    async def test_reuses_existing_directory(self, mgr):
        ws1 = await mgr.create_for_issue("proj-#42")
        ws2 = await mgr.create_for_issue("proj-#42")
        assert ws1.path == ws2.path
        assert ws2.created_now is False

    @pytest.mark.asyncio
    async def test_path_outside_root_raises(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig()
        mgr = WorkspaceManager(config, hooks)
        with pytest.raises(WorkspaceError):
            await mgr.create_for_issue("../../etc/passwd")

    @pytest.mark.asyncio
    async def test_after_create_hook_runs_on_new(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig(after_create="touch hook_ran.txt", timeout_ms=5000)
        mgr = WorkspaceManager(config, hooks)
        ws = await mgr.create_for_issue("proj-1")
        assert (ws.path / "hook_ran.txt").exists()

    @pytest.mark.asyncio
    async def test_after_create_hook_not_on_reuse(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig(after_create="touch hook_ran.txt", timeout_ms=5000)
        mgr = WorkspaceManager(config, hooks)
        ws1 = await mgr.create_for_issue("proj-1")
        (ws1.path / "hook_ran.txt").unlink()
        ws2 = await mgr.create_for_issue("proj-1")
        assert not (ws2.path / "hook_ran.txt").exists()

    @pytest.mark.asyncio
    async def test_after_create_failure_removes_dir(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig(after_create="exit 1", timeout_ms=5000)
        mgr = WorkspaceManager(config, hooks)
        with pytest.raises(WorkspaceError):
            await mgr.create_for_issue("proj-fail")
        assert not (tmp_path / "proj-fail").exists()


class TestCleanup:
    @pytest.mark.asyncio
    async def test_cleanup_removes_directory(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig()
        mgr = WorkspaceManager(config, hooks)
        ws = await mgr.create_for_issue("proj-1")
        assert ws.path.is_dir()
        await mgr.cleanup("proj-1")
        assert not ws.path.exists()

    @pytest.mark.asyncio
    async def test_cleanup_nonexistent_is_noop(self, tmp_path):
        config = WorkspaceConfig(root=tmp_path)
        hooks = HooksConfig()
        mgr = WorkspaceManager(config, hooks)
        await mgr.cleanup("proj-nope")  # Should not raise
