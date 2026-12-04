"""Tests for workflow loader."""

import pytest

from symphony.errors import WorkflowError
from symphony.workflow import WorkflowLoader


class TestWorkflowParsing:
    def test_parse_valid_workflow(self, tmp_workflow):
        loader = WorkflowLoader(tmp_workflow)
        wf = loader.load()
        assert wf.config["tracker"]["kind"] == "gitlab"
        assert "{{ issue.identifier }}" in wf.prompt_template

    def test_parse_no_front_matter(self, tmp_path):
        wf_file = tmp_path / "WORKFLOW.md"
        wf_file.write_text("Just a prompt template")
        loader = WorkflowLoader(wf_file)
        wf = loader.load()
        assert wf.config == {}
        assert wf.prompt_template == "Just a prompt template"

    def test_parse_empty_front_matter(self, tmp_path):
        wf_file = tmp_path / "WORKFLOW.md"
        wf_file.write_text("---\n---\nPrompt here")
        loader = WorkflowLoader(wf_file)
        wf = loader.load()
        assert wf.config == {}
        assert wf.prompt_template == "Prompt here"

    def test_missing_file_raises(self, tmp_path):
        loader = WorkflowLoader(tmp_path / "MISSING.md")
        with pytest.raises(WorkflowError) as exc_info:
            loader.load()
        assert exc_info.value.code == "missing_workflow_file"

    def test_non_map_front_matter_raises(self, tmp_path):
        wf_file = tmp_path / "WORKFLOW.md"
        wf_file.write_text("---\n- list item\n---\nPrompt")
        loader = WorkflowLoader(wf_file)
        with pytest.raises(WorkflowError) as exc_info:
            loader.load()
        assert exc_info.value.code == "workflow_front_matter_not_a_map"

    def test_invalid_yaml_raises(self, tmp_path):
        wf_file = tmp_path / "WORKFLOW.md"
        wf_file.write_text("---\n: invalid: yaml:\n---\nPrompt")
        loader = WorkflowLoader(wf_file)
        with pytest.raises(WorkflowError) as exc_info:
            loader.load()
        assert exc_info.value.code == "workflow_parse_error"
