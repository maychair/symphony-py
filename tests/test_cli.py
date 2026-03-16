"""Tests for CLI entry point."""

import pytest

from symphony.cli import parse_args


class TestArgParsing:
    def test_default_workflow_path(self):
        args = parse_args([])
        assert args.workflow_path == "./WORKFLOW.md"
        assert args.port is None

    def test_explicit_workflow_path(self):
        args = parse_args(["/path/to/WORKFLOW.md"])
        assert args.workflow_path == "/path/to/WORKFLOW.md"

    def test_port_flag(self):
        args = parse_args(["--port", "8080"])
        assert args.port == 8080

    def test_both_args(self):
        args = parse_args(["/path/wf.md", "--port", "3000"])
        assert args.workflow_path == "/path/wf.md"
        assert args.port == 3000
