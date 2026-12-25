"""Structured worker questions. Only validate new tool input, never stored questions."""
from typing import Annotated

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator


def plain(value: str) -> str:
    if "<!--" in value or not value.strip():
        raise ValueError("Expected nonempty text without hidden markers")
    return value.strip()


Text = Annotated[str, Field(min_length=1), AfterValidator(plain)]


class Option(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    label: Text
    impact: Text
    recommended: bool


class Acceptance(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    changes_acceptance: bool
    detail: str

    @model_validator(mode="after")
    def check_change(self):
        if self.changes_acceptance or self.detail:
            self.detail = plain(self.detail)
        return self


class Decision(BaseModel):
    decision_point: Text
    why_escalated: Text
    options: list[Option] = Field(min_length=2, max_length=3, description="Recommend exactly one option.")
    acceptance_impact: Acceptance

    @model_validator(mode="after")
    def check_options(self):
        if len(self.decision_point.splitlines()) != 1:
            raise ValueError("Use a single line for the decision point")
        if sum(option.recommended for option in self.options) != 1:
            raise ValueError("Recommend exactly one option")
        return self


class Blocked(BaseModel):
    missing_condition: Text
    verified_so_far: Text
    resume_trigger: Text


CARDS = {"decision": Decision, "blocked": Blocked}


def tool_schema():
    schema = {"type": "object", "required": ["kind"], "properties": {
        "kind": {"enum": ["progress", "decision", "review", "blocked"]},
        "message": {"type": "string"}, "reason": {"type": "string"},
        "continue_after": {"enum": ["merged"]}, "url": {"type": "string"}, "version": {"type": "string"}},
        "allOf": []}
    for kind, model in CARDS.items():
        spec = model.model_json_schema()
        schema["properties"].update(spec["properties"])
        schema.setdefault("$defs", {}).update(spec.get("$defs", {}))
        schema["allOf"].append({"if": {"properties": {"kind": {"const": kind}}},
                                "then": {"required": spec["required"]}})
    schema["properties"]["options"].update(
        contains={"properties": {"recommended": {"const": True}}}, minContains=1, maxContains=1)
    schema["$defs"]["Acceptance"].update({
        "if": {"properties": {"changes_acceptance": {"const": True}}},
        "then": {"properties": {"detail": {"pattern": r"\S"}}},
    })
    return schema


def card(args):
    kind = args["kind"]
    fields = CARDS[kind].model_validate(args, strict=True).model_dump()
    summary = fields.get("decision_point") or fields["missing_condition"]
    return {"kind": kind, "message": summary.splitlines()[0], **fields}


def details(question):
    model = CARDS.get(question.get("kind"))
    if not model or not model.model_fields.keys() <= question.keys():
        return {}
    return {key: question[key] for key in model.model_fields}


def markdown(q):
    fields = details(q)
    if not fields:
        return q["message"]
    if q["kind"] == "blocked":
        return (f"**缺少条件** {q['missing_condition']}\n\n**已验证** {q['verified_so_far']}"
                f"\n\n**恢复条件** {q['resume_trigger']}")
    impact = q["acceptance_impact"]
    label = "**⚠ 需变更验收标准，须明确批准**" if impact["changes_acceptance"] else "**验收标准不变**"
    options = "\n".join(f"- {'**推荐** ' if o['recommended'] else ''}{o['label']} — {o['impact']}"
                        for o in q["options"])
    return (f"**请决定** {q['decision_point']}\n\n**升级原因** {q['why_escalated']}\n\n"
            f"{label} {impact['detail']}\n\n{options}")
