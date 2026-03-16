"""Shared test fixtures."""

import pytest


@pytest.fixture
def tmp_workflow(tmp_path):
    """Create a temporary WORKFLOW.md with valid front matter."""
    wf = tmp_path / "WORKFLOW.md"
    wf.write_text(
        "---\n"
        "tracker:\n"
        "  kind: gitlab\n"
        "  api_key: $GITLAB_API_TOKEN\n"
        "  project_slug: group/project\n"
        "---\n"
        "You are working on {{ issue.identifier }}: {{ issue.title }}\n"
    )
    return wf
