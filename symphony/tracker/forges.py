"""Native GitLab and GitHub identities, events, history and repository operations."""
from __future__ import annotations

import asyncio
import re
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from urllib.parse import quote, urlencode, urlsplit

from symphony.domain import SourceRef, TaskKind, TaskRef, digest
from symphony.tracker.decisions import timestamp_us
from symphony.tracker.repository import NativeRequestError, RepositoryPlatform


class GitLabPlatform(RepositoryPlatform):
    provider, change_kind = "gitlab", "mr"

    def __init__(self, *args, provider, **kwargs):
        super().__init__(*args, provider=provider, **kwargs)
        checks = provider.get("delivery_checks")
        if "delivery_checks" in provider and (not isinstance(checks, dict) or not checks):
            raise ValueError("GitLab delivery_checks must contain one or more named checks")
        for name, rule in (checks or {}).items():
            actor = rule.get("publisher_id") if isinstance(rule, dict) else rule
            if not isinstance(name, str) or not name.strip() or type(actor) is not int or actor < 1:
                raise ValueError("GitLab delivery checks require a status name and a native publisher ID")
            if isinstance(rule, dict):
                template = rule.get("ref_template")
                if (set(rule) != {"publisher_id", "ref_template"} or not isinstance(template, str)
                        or not ("{sha}" in template or "{short_sha}" in template)
                        or not re.fullmatch(r"[A-Za-z0-9_./*?-]+", template.replace("{sha}", "sha").replace("{short_sha}", "sha"))):
                    raise ValueError("GitLab ref_template must be a ref pattern containing {sha} or {short_sha}")
        self.delivery_checks = checks

    def route(self, ref: SourceRef) -> str:
        self.check_scope(ref)
        self.source(ref.kind, ref.key)
        return ("/issues/" if ref.kind == "issue" else "/merge_requests/") + ref.key

    def url(self, ref: SourceRef) -> str:
        return self.web_base + "/-" + self.route(ref)

    async def object(self, ref: SourceRef) -> dict:
        item = await self.api.request(self.route(ref))
        if str(item["project_id"]) != self.scope or str(item["iid"]) != ref.key:
            raise ValueError("GitLab returned a different repository or IID")
        url = self.url(ref)
        if item["web_url"] not in (url, url.replace("/-/issues/", "/-/work_items/")):
            raise ValueError("Unexpected GitLab object URL")
        obj = dict(title=item["title"], description=item.get("description") or "", state=item["state"], url=url,
                   labels=item.get("labels", []), closed_at=item.get("closed_at"),
                   assignees=[str(a["id"]) for a in item.get("assignees") or []], created_at=item.get("created_at"))
        if len(item.get("assignees") or []) == 1:
            obj["owner_login"] = item["assignees"][0]["username"]
        if ref.kind == "mr":
            reviewers = item.get("reviewers") or []
            approved = item.get("approved") is True or item.get("detailed_merge_status") == "approved" or bool(item.get("approved_by"))
            obj.update(head=item.get("sha") or "", base=(item.get("diff_refs") or {}).get("base_sha") or "",
                       pipeline=item.get("head_pipeline") or {},
                       target=item.get("target_branch") or "", source_branch=item.get("source_branch") or "",
                       author=str(item["author"]["id"]),
                       reviewers=[str(r["id"]) for r in reviewers], approved=approved,
                       reviewer_login=next((r["username"] for r in reviewers if str(r["id"]) == self.reviewer), ""),
                       merged_at=item.get("merged_at"),
                       merged_version=(item.get("merge_commit_sha") or item.get("squash_commit_sha") or item.get("sha") or "")
                       if item["state"] == "merged" else "")
        return obj

    async def change_evidence(self, ref, change):
        head, route = change["head"], self.route(ref)
        approvals, versions, notes = await asyncio.gather(
            self.api.request(route + "/approvals"), self.api.pages(route + "/versions"), self.notes(ref))
        latest = max(versions, key=lambda v: int(v["id"]), default={})
        since = timestamp_us(latest.get("created_at"))
        actors = {str(a["user"]["id"]) for a in approvals.get("approved_by", [])}
        reviews = [n["url"] for n in notes if n.get("system") and n.get("body") == "approved this merge request"
                   and str(n["author"]["id"]) in actors and str(n["author"]["id"]) != change["author"]
                   and since and timestamp_us(n.get("created_at")) > since and latest.get("head_commit_sha") == head]
        checks = []
        if self.delivery_checks:
            statuses = await self.api.pages(f"/repository/commits/{head}/statuses?all=true") if head else []
            source_branch = change.get("source_branch")
            refs = {None, "", f"refs/merge-requests/{ref.key}/head"}
            if source_branch:
                refs.update((source_branch, f"refs/heads/{source_branch}"))
            matched = {}
            for status in statuses:
                name, ident = status.get("name"), status.get("id")
                if type(ident) is not int or name not in self.delivery_checks or status.get("sha") != head:
                    continue
                rule = self.delivery_checks[name]
                actor = (status.get("author") or {}).get("id")
                status_ref = status.get("ref")
                if isinstance(rule, dict):
                    template = rule["ref_template"].replace("{short_sha}", head[:8]).replace("{sha}", head)
                    valid = actor == rule["publisher_id"] and isinstance(status_ref, str) and fnmatchcase(status_ref, template)
                else:
                    valid = actor == rule and status_ref in refs
                if valid and ident > matched.get(name, {}).get("id", 0):
                    matched[name] = status
            checks = [s["id"] for s in matched.values() if s.get("status") == "success"]
            if len(checks) != len(self.delivery_checks):
                checks = []
        else:
            pipeline = change["pipeline"]
            ident, project = pipeline.get("id"), pipeline.get("project_id")
            if (type(ident) is int and ident > 0 and pipeline.get("sha") == head and pipeline.get("status") == "success"
                    and (project is None or str(project) == self.scope)):
                try:
                    native = await self.api.request(f"/pipelines/{ident}")
                except NativeRequestError as error:
                    if error.identity_failure or error.status != 404:
                        raise
                    native = {}
                if (native.get("id") == ident and str(native.get("project_id")) == self.scope
                        and native.get("sha") == head and native.get("status") == "success"
                        and native.get("source") in {"push", "merge_request_event"}):
                    checks = [ident]
        if not reviews:
            reviewed = self.previous(TaskRef(source=ref, kind=TaskKind.REVIEW))
            attempt = reviewed.attempt if reviewed else None
            result = attempt.submitted if attempt and attempt.submitted else {}
            fixed = {key: change[key] for key in ("head", "base", "target")}
            legacy = bool(attempt and attempt.legacy)
            verdict = result if legacy and "result" not in result else result.get("result")
            policy_sha = self.legacy_review_policy if legacy else self.instructions
            passed = (isinstance(verdict, dict) and bool(policy_sha)
                      and result.get("status") in {"completed", "passed"} and verdict.get("protocol") == 3
                      and verdict.get("status") == "passed" and verdict.get("head") == fixed["head"]
                      and verdict.get("base") == fixed["base"] and verdict.get("policy_sha") == policy_sha)
            if (attempt and attempt.stopped and attempt.role == "review" and attempt.stop_evidence
                    and attempt.review_inputs == fixed and attempt.input_version == digest([fixed, self.instructions])
                    and passed):
                if self.policy.publish_results:
                    candidates = [result.get("url")]
                    if legacy:
                        candidates.append(result.get("comment_url"))
                        if isinstance(result.get("artifacts"), list):
                            candidates.extend(artifact.get("url") for artifact in result["artifacts"] if isinstance(artifact, dict))
                    pattern = re.compile(re.escape(self.url(ref)) + r"#note_[1-9][0-9]*")
                    anchors = {url for url in candidates if isinstance(url, str) and pattern.fullmatch(url)}
                    body = result.get("body")
                    marker = digest(self.review_work(ref))
                    if isinstance(body, str) and body.strip():
                        expected = body.rstrip()
                        # Older published records were verified before stable markers were introduced.
                        # Technical proof is bound by the stopped attempt and exact original comment.
                        if legacy or expected.endswith(f"\n\n<!-- symphony-review: {marker} -->"):
                            reviews = [note["url"] for note in notes if note.get("url") in anchors and not note.get("system")
                                       and (note.get("body") or "").rstrip() == expected]
                else:
                    reviews = [attempt.stop_evidence]
        return {"head": head, "checks": checks, "review": reviews}

    async def list_refs(self):
        refs = []
        if self.policy.issue_enabled:
            for label in set(self.issue_labels + self.legacy_states + ["symphony:todo"]):
                qs = urlencode({"state": "opened", "labels": label})
                refs.extend(self.source("issue", x["iid"]) for x in await self.api.pages("/issues?" + qs))
        watch_merges = self.enable_merge_cleanup and not self.event_driven
        if watch_merges or self.policy.review_enabled and self.reviewer:
            filters = {"state": "opened"}
            if not watch_merges:
                filters["reviewer_id"] = self.reviewer
            refs.extend(self.source("mr", x["iid"]) for x in await self.api.pages("/merge_requests?" + urlencode(filters)))
        return refs

    async def merged_refs(self, since):
        updated = datetime.fromtimestamp(since // 1_000_000, UTC).isoformat()
        query = urlencode({"state": "merged", "updated_after": updated})
        return [self.source("mr", item["iid"]) for item in await self.api.pages("/merge_requests?" + query)]

    async def notes(self, ref):
        if ref.kind == "mr":
            discussions = await self.api.pages(self.route(ref) + "/discussions")
            rows = [note for disc in discussions for note in disc["notes"]]
        else:
            rows = await self.api.pages(self.route(ref) + "/notes?order_by=created_at&sort=asc")
        return [{**n, "url": f"{self.url(ref)}#note_{n['id']}"} for n in rows]

    async def labels(self, ref):
        return await self.api.pages(self.route(ref) + "/resource_label_events")

    async def issue_body_since(self, ref, issue, notes):
        created = timestamp_us(issue.get("created_at"))
        edited = 0
        for note in notes:
            if note.get("system") and (note.get("body") or "").startswith(
                    ("changed the description", "marked the checklist item ", "marked the task ")):
                changed = timestamp_us(note.get("updated_at")) or timestamp_us(note.get("created_at"))
                if not changed:
                    raise ValueError("GitLab returned an undated Issue description change")
                edited = max(edited, changed)
        return max(created, edited + 1) if created else 0

    async def add_note(self, ref, body, discussion):
        if re.search(r"(?m)^[ \t]*/[A-Za-z]\w*(?:\s|$)", body):
            raise ValueError("Comment contains a GitLab quick action")
        await self.api.request(self.route(ref) + ("/discussions" if discussion else "/notes"), "POST", {"body": body})

    async def set_labels(self, ref, add, remove):
        changes = {k: ",".join(sorted(v)) for k, v in (("add_labels", add), ("remove_labels", remove)) if v}
        if changes:
            await self.api.request(self.route(ref), "PUT", changes)

    async def close_issue(self, ref):
        if ref.kind != "issue":
            raise ValueError("Issue closure requires an Issue")
        await self.api.request(self.route(ref), "PUT", {"state_event": "close"})

    async def reopen_issue(self, ref):
        if ref.kind != "issue":
            raise ValueError("Reopen requires an Issue")
        await self.api.request(self.route(ref), "PUT", {"state_event": "reopen"})

    def change_number(self, url):
        match = re.fullmatch(re.escape(self.web_base) + r"/-/merge_requests/([1-9][0-9]*)", url)
        return match[1] if match else ""

    def hint(self, payload, event):
        kind = payload.get("object_kind")
        obj = payload.get("object_attributes") or {}
        project = payload.get("project") or {}
        if str(project.get("id")) != self.scope or project.get("path_with_namespace") != self.slug:
            return []
        source = None
        if kind == "issue" and event == "Issue Hook" and str(obj.get("project_id")) == self.scope:
            source = self.source("issue", obj["iid"])
        elif kind == "merge_request" and event == "Merge Request Hook" and str(obj.get("target_project_id")) == self.scope:
            source = self.source("mr", obj["iid"])
        elif kind == "note" and event == "Note Hook":
            if obj.get("noteable_type") == "Issue":
                issue = payload.get("issue") or {}
                if str(issue.get("project_id")) == self.scope:
                    source = self.source("issue", issue["iid"])
            elif obj.get("noteable_type") == "MergeRequest":
                mr = payload.get("merge_request") or {}
                if str(mr.get("target_project_id")) == self.scope:
                    source = self.source("mr", mr["iid"])
        return [source] if source and self.included(source) else []


class GitHubPlatform(RepositoryPlatform):
    provider, change_kind = "github", "pr"

    def route(self, ref, *, issue=False):
        self.check_scope(ref)
        self.source(ref.kind, ref.key)
        return ("/issues/" if issue or ref.kind == "issue" else "/pulls/") + ref.key

    def url(self, ref):
        return self.web_base + ("/issues/" if ref.kind == "issue" else "/pull/") + ref.key

    async def object(self, ref):
        item = await self.api.request(self.route(ref))
        url = self.url(ref)
        if str(item["number"]) != ref.key or item["html_url"] != url:
            raise ValueError("GitHub returned a different repository, kind or number")
        if ref.kind == "issue" and "pull_request" in item:
            raise ValueError("GitHub PR returned for Issue")
        obj = dict(title=item["title"], description=item.get("body") or "", state=item["state"], url=url,
                   labels=[x["name"] for x in item.get("labels", [])], closed_at=item.get("closed_at"),
                   assignees=[str(a["id"]) for a in item.get("assignees") or []])
        if len(item.get("assignees") or []) == 1:
            obj["owner_login"] = item["assignees"][0]["login"]
        if ref.kind == "pr":
            if str(item["base"]["repo"]["id"]) != self.scope:
                raise ValueError("PR base repository changed")
            reviewers = item["requested_reviewers"]
            obj.update(head=(item.get("head") or {}).get("sha") or "", base=item["base"]["sha"], target=item["base"]["ref"],
                       author=str(item["user"]["id"]), reviewers=[str(r["id"]) for r in reviewers],
                       reviewer_login=next((r["login"] for r in reviewers if str(r["id"]) == self.reviewer), ""),
                       state="merged" if item.get("merged") else item["state"], approved=False,
                       merged_at=item.get("merged_at"),
                       merged_version=item.get("merge_commit_sha") if item.get("merged") else "")
        return obj

    async def list_refs(self):
        refs = []
        if self.policy.issue_enabled:
            filters = self.issue_labels + ["symphony:todo"]
            for label in set(filters):
                items = await self.api.pages("/issues?" + urlencode({"state": "open", "labels": label}))
                refs.extend(self.source("issue", x["number"]) for x in items if "pull_request" not in x)
        watch_merges = self.enable_merge_cleanup and not self.event_driven
        if watch_merges or self.policy.review_enabled:
            items = await self.api.pages("/pulls?state=open")
            refs.extend(self.source("pr", x["number"]) for x in items
                        if watch_merges or any(str(r["id"]) == self.reviewer for r in x["requested_reviewers"]))
        return refs

    async def merged_refs(self, since):
        refs = []
        page = 1
        while True:
            items = await self.api.request(f"/pulls?state=closed&sort=updated&direction=desc&per_page=100&page={page}")
            if not isinstance(items, list):
                raise ValueError("Native closed pull request list must be an array")
            for item in items:
                updated = timestamp_us(item.get("updated_at"))
                if not updated:
                    raise ValueError("Native closed pull request has no valid updated_at")
                if updated < since:
                    return refs
                merged = timestamp_us(item.get("merged_at"))
                if merged >= since:
                    refs.append(self.source("pr", item["number"]))
            if len(items) < 100:
                return refs
            page += 1

    async def change_evidence(self, ref, change):
        head = change["head"]
        if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", head or ""):
            return {"head": head or "", "checks": [], "review": []}
        route = "/commits/" + head
        runs, statuses, reviews = await asyncio.gather(
            self.api.pages(route + "/check-runs?filter=latest", key="check_runs"),
            self.api.pages(route + "/statuses"), self.api.pages(self.route(ref) + "/reviews"))
        latest = {}
        for status in statuses:  # GitHub returns the newest status for each context first.
            latest.setdefault(status["context"], status)
        checks = []
        if (all(r.get("head_sha") == head and r["status"] == "completed" and r.get("conclusion") in {
                "success", "neutral", "skipped"} for r in runs)
                and all(s["state"] == "success" for s in latest.values())):
            checks = [r["id"] for r in runs if r.get("conclusion") == "success"] + [s["id"] for s in latest.values()]
        opinions = {}
        for review in sorted(reviews, key=lambda r: r["id"]):
            actor = str(review["user"]["id"])
            if actor != change["author"] and review["state"] in {"APPROVED", "CHANGES_REQUESTED", "DISMISSED"}:
                opinions[actor] = review
        fixed = [r for r in opinions.values() if r.get("commit_id") == head]
        approved = [r["html_url"] for r in fixed if r["state"] == "APPROVED"] if all(
            r["state"] != "CHANGES_REQUESTED" for r in opinions.values()) else []
        return {"head": head, "checks": checks, "review": approved}

    async def notes(self, ref):
        items = await self.api.pages(self.route(ref, issue=True) + "/comments")
        notes = [{**n, "author": n["user"], "url": n["html_url"]} for n in items
                 if n["html_url"] == f"{self.url(ref)}#issuecomment-{n['id']}"]
        if ref.kind == "pr":
            for review in await self.api.pages(self.route(ref) + "/reviews"):
                if review["state"] == "PENDING":
                    continue
                url = f"{self.url(ref)}#pullrequestreview-{review['id']}"
                if review["html_url"] == url:
                    notes.append(dict(id=review["id"], url=url, author=review["user"], body=review["body"],
                                      created_at=review["submitted_at"], updated_at=review["submitted_at"],
                                      state=review["state"]))
        return notes

    async def labels(self, ref):
        items = await self.api.pages(self.route(ref, issue=True) + "/events")
        return [{**d, "action": "add" if d["event"] == "labeled" else "remove", "user": d["actor"]}
                for d in items if d["event"] in {"labeled", "unlabeled"}]

    async def issue_body_since(self, ref, issue, notes):
        self.check_scope(ref)
        owner, name = self.slug.split("/")
        data = await self.api.github_query(
            "query($owner:String!,$name:String!,$number:Int!){repository(owner:$owner,name:$name){"
            "databaseId issue(number:$number){number url body createdAt lastEditedAt}}}",
            {"owner": owner, "name": name, "number": int(ref.key)})
        repo = data.get("repository") or {}
        native = repo.get("issue") or {}
        if (str(repo.get("databaseId")) != self.scope or str(native.get("number")) != ref.key
                or native.get("url") != issue["url"] or (native.get("body") or "") != issue["description"]):
            raise ValueError("GitHub Issue changed during native metadata read")
        created = timestamp_us(native.get("createdAt"))
        edited = timestamp_us(native.get("lastEditedAt"))
        if not created or native.get("lastEditedAt") is not None and not edited:
            raise ValueError("GitHub returned invalid Issue edit times")
        return max(created, edited + 1)

    async def add_note(self, ref, body, discussion):
        await self.api.request(self.route(ref, issue=True) + "/comments", "POST", {"body": body})

    async def set_labels(self, ref, add, remove):
        base = self.route(ref, issue=True) + "/labels"
        for label in sorted(remove):
            try:
                await self.api.request(base + "/" + quote(label, safe=""), "DELETE")
            except NativeRequestError as exc:
                if exc.status != 404:
                    raise
        if add:
            await self.api.request(base, "POST", {"labels": sorted(add)})

    async def close_issue(self, ref):
        if ref.kind != "issue":
            raise ValueError("Issue closure requires an Issue")
        await self.api.request(self.route(ref), "PATCH", {"state": "closed"})

    async def reopen_issue(self, ref):
        if ref.kind != "issue":
            raise ValueError("Reopen requires an Issue")
        await self.api.request(self.route(ref), "PATCH", {"state": "open"})

    def change_number(self, url):
        match = re.fullmatch(re.escape(self.web_base) + r"/pull/([1-9][0-9]*)", url)
        return match[1] if match else ""

    def hint(self, payload, event):
        repo = payload.get("repository") or {}
        if str(repo.get("id")) != self.scope or repo.get("full_name") != self.slug:
            return []
        if event in {"issues", "issue_comment"} and payload.get("issue"):
            item = payload["issue"]
            ref = self.source("pr" if "pull_request" in item else "issue", item["number"])
        elif event in {"pull_request", "pull_request_review", "pull_request_review_comment"} and payload.get("pull_request"):
            pr = payload["pull_request"]
            if str(pr["base"]["repo"]["id"]) != self.scope:
                return []
            ref = self.source("pr", pr["number"])
        else:
            return []
        return [ref] if self.included(ref) else []
