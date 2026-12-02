import asyncio
import json

import httpx
import pytest
import respx

from symphony.judge import JudgeConfig, JudgeError, OpenAIJudge


URL = "https://api.openai.com/v1/decisions"


def completed(intent):
    return {"model": "deployment-model", "answers": [
        {"type": "choice", "name": "intent", "choice": intent}
    ]}


@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize(("question", "intent"), [
    (None, "pause"), (None, "resume"), (None, "abstain"), ("Use blue or red?", "reply"),
])
async def test_judge_sends_only_intent_context_and_returns_classification(question, intent):
    post = respx.post(URL).respond(json=completed(intent))
    judge = OpenAIJudge(JudgeConfig(model="deployment-model"), "synthetic-key")
    comment = "合成评论"
    assert await judge.classify(comment, question) == intent
    assert post.call_count == 1
    request = post.calls.last.request
    assert request.headers["Authorization"] == "Bearer synthetic-key"
    payload = json.loads(request.content)
    assert payload["model"] == "deployment-model"
    assert set(payload) == {"model", "input", "questions"}
    assert json.loads(payload["input"]) == {"comment": comment, "question": question}
    question_spec, = payload["questions"]
    assert (question_spec["type"], question_spec["name"]) == ("choice", "intent")
    assert [option["value"] for option in question_spec["choices"]] == (
        ["pause", "resume", "reply", "abstain"] if question else ["pause", "resume", "abstain"]
    )



@pytest.mark.asyncio
@respx.mock
@pytest.mark.parametrize("response", [
    {"answers": []},
    {"answers": [{"type": "refusal", "name": "intent", "reason": "untrusted-provider-text"}]},
    {"answers": "untrusted-provider-text"},
    {"answers": [{"type": "choice", "name": "wrong", "choice": "pause"}]},
    completed("approve"),
    completed("reply"),
])
async def test_judge_rejects_unusable_responses(response):
    post = respx.post(URL).respond(json=response)
    judge = OpenAIJudge(JudgeConfig(model="deployment-model"), "synthetic-key")
    with pytest.raises(JudgeError) as error:
        await judge.classify("synthetic-comment", None)
    assert "untrusted-provider-text" not in str(error.value)
    assert post.call_count == 1


@pytest.mark.asyncio
@respx.mock
async def test_judge_does_not_redirect_or_expose_http_error_details():
    post = respx.post(URL).respond(
        status_code=307, headers={"Location": "https://example.org/redirect"},
        text="untrusted-provider-text",
    )
    judge = OpenAIJudge(JudgeConfig(model="deployment-model"), "synthetic-key")
    with pytest.raises(JudgeError, match="HTTP 307") as error:
        await judge.classify("synthetic-comment", None)
    assert str(error.value) == "Judge request returned HTTP 307"
    assert post.call_count == 1


@pytest.mark.asyncio
@respx.mock
async def test_judge_times_out_without_retrying():
    calls = 0

    async def slow_response(_request):
        nonlocal calls
        calls += 1
        await asyncio.Event().wait()
        return httpx.Response(200, json=completed("pause"))

    respx.post(URL).mock(side_effect=slow_response)
    judge = OpenAIJudge(JudgeConfig(model="deployment-model", timeout_seconds=0.05), "synthetic-key")
    with pytest.raises(JudgeError, match="timed out"):
        await judge.classify("synthetic-comment", None)
    assert calls == 1


def test_judge_loads_model_from_deployment(tmp_path):
    config = tmp_path / "judge.json"
    config.write_text('{"model":"deployment-model"}', encoding="utf-8")
    assert JudgeConfig.load(None) is None
    judge = JudgeConfig.load(config)
    assert judge.model == "deployment-model"
    assert judge.mode == "shadow"
    assert judge.timeout_seconds == 15


@pytest.mark.parametrize("payload", [
    {}, {"model": " "}, {"model": "deployment-model", "mode": "bad"},
    {"model": "deployment-model", "timeout_seconds": 0},
    {"model": "deployment-model", "timeout_seconds": 61},
    {"model": "deployment-model", "timeout_seconds": "15"},
    {"model": "deployment-model", "endpoint": "untrusted-config-data"},
])
def test_judge_rejects_invalid_deployment_without_exposing_contents(tmp_path, payload):
    config = tmp_path / "judge.json"
    config.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError) as error:
        JudgeConfig.load(config)
    assert str(error.value) == "Invalid Judge deployment configuration"
