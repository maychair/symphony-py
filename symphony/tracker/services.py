"""Polling task-platform implementations for the other supported tracker contracts."""
from __future__ import annotations

import asyncio
import os
from urllib.parse import quote, urlsplit, unquote

import httpx

from symphony.domain import Observation, Phase, Readback, SourceRef, TaskRef, canonical, digest
from symphony.platform import TaskPlatform, observation_event


class PollingPlatform(TaskPlatform):
    def __init__(self, name, scope, policy, interval, active, terminal):
        super().__init__(name, scope, policy)
        self.interval, self.active, self.terminal = interval / 1000, set(active), set(terminal)
        self.refresh = asyncio.Event()
        self.journal = None

    async def listen(self, cursor, emit):
        versions = dict(cursor.get("versions", {}))
        serial = int(cursor.get("sequence", 0))
        while True:
            self.refresh.clear()
            seen = set()
            rows = list(await self.discover())
            if self.journal:
                known = {obs.source for obs in rows}
                for task in self.journal.list_tasks(self.platform_id):
                    if task.ref.source not in known:
                        rows.append(await self.read(task.ref.source))
            for obs in rows:
                key = obs.source.key
                if key in seen:
                    continue
                seen.add(key)
                revision = digest(obs)
                if versions.get(key) != revision:
                    ref = TaskRef(source=obs.source)
                    previous = self.journal.get(ref) if self.journal else None
                    serial += 1
                    versions[key] = revision
                    await emit([observation_event(ref, obs, previous.observation if previous else None, str(serial))],
                               {"versions": versions, "sequence": serial})
            try:
                await asyncio.wait_for(self.refresh.wait(), max(0.1, self.interval))
            except TimeoutError:
                pass

    def state_callbacks(self):
        return {}

    async def readback(self, call):
        return Readback(status="unknown")

    def observe(self, key, title, desc, state, owner, labels, url, *, blocked=False, closed_at=None):
        return Observation(source=SourceRef(platform_id=self.platform_id, scope=self.scope, kind="issue", key=str(key)),
                title=title, description=desc or "", native_state="closed" if state in self.terminal or closed_at else state,
                closed_at=closed_at, routed=state in self.active and not blocked and not closed_at, url=url,
                board_member="symphony:todo" in labels, assignees=[str(owner)] if owner else [],
                source_data={"labels": labels, "native_state": state, "blocked": blocked})


class MemoryPlatform(PollingPlatform):
    def __init__(self, name, scope, policy, interval, active, terminal, tasks):
        super().__init__(name, scope, policy, interval, active, terminal)
        self.records = {}
        for record in tasks:
            self.put(record)

    @property
    def native_scope(self):
        return "memory", self.scope

    def put(self, record):
        key = str(record["id"])
        self.records[key] = self.observe(key, record["title"], record.get("description"), record["state"],
                                         record.get("assignee"), record.get("labels", []), "memory:" + self.scope + "/" + key,
                                         blocked=bool(record.get("blocked")), closed_at=record.get("closed_at"))
        self.refresh.set()

    async def discover(self):
        return list(self.records.values())

    async def read(self, ref):
        self.check_scope(ref)
        return self.records[ref.key]


class HostedPlatform(PollingPlatform):
    def __init__(self, name, scope, policy, interval, active, terminal, endpoint, *, headers=None, auth=None):
        super().__init__(name, scope, policy, interval, active, terminal)
        url = urlsplit(endpoint)
        if url.scheme not in {"http", "https"} or not url.netloc or url.username or url.password or url.query:
            raise ValueError("Invalid service endpoint")
        self.endpoint = endpoint.rstrip("/")
        self.client = httpx.AsyncClient(headers=headers, auth=auth, follow_redirects=False, timeout=30)

    @property
    def native_scope(self):
        return type(self).__name__, self.endpoint, self.scope

    async def request(self, method, path, query=None, body=None):
        parsed = urlsplit(path)
        if (parsed.scheme or parsed.netloc or parsed.fragment or path and not path.startswith("/") or "\\" in path
                or any(s in {".", ".."} for s in unquote(path).split("/"))):
            raise ValueError("Native request must stay on the configured endpoint")
        res = await self.client.request(method, self.endpoint + path, params=query, json=body)
        res.raise_for_status()
        return res.json() if res.content else {}

    @property
    def agent_tools(self):
        if self.tool_name == "linear_graphql":
            fields = {"query": {"type": "string"}, "variables": {"type": "object"}}
            required = ["query"]
        else:
            fields = {"method": {"enum": ["GET", "POST", "PUT", "DELETE"]}, "path": {"type": "string"},
                      "query": {"type": "object"}, "body": {}}
            required = ["method", "path"]
        return [{"name": self.tool_name, "description": "Call the configured native task platform.",
                 "inputSchema": {"type": "object", "properties": fields, "required": required}}]

    async def native_tool(self, args):
        method = args["method"].upper()
        path = args["path"]
        if method not in {"GET", "POST", "PUT", "DELETE"} or not path.startswith(self.prefix):
            raise ValueError("Invalid native request")
        return await self.request(method, path, args.get("query"), args.get("body"))

    async def close(self):
        await self.client.aclose()


class LinearPlatform(HostedPlatform):
    tool_name = "linear_graphql"
    fields = """id identifier title description url updatedAt completedAt canceledAt
                project { slugId } assignee { id } state { name }
                labels { nodes { name } } inverseRelations { nodes { type issue { state { name } } } }"""

    async def native_tool(self, args):
        data = await self.request("POST", "", body={"query": args["query"], "variables": args.get("variables", {})})
        if data.get("errors"):
            raise ValueError("Linear rejected the operation")
        return data["data"]

    def normalize(self, item):
        if (item.get("project") or {}).get("slugId") != self.scope:
            raise ValueError("Linear issue is outside the configured project")
        blockers = item.get("inverseRelations", {}).get("nodes", [])
        blocked = any(r["type"] == "blocks" and r["issue"]["state"]["name"] not in self.terminal for r in blockers)
        return self.observe(item["id"], item["title"], item.get("description"), item["state"]["name"],
                            (item.get("assignee") or {}).get("id"), [l["name"] for l in item["labels"]["nodes"]],
                            item["url"], blocked=blocked, closed_at=item.get("completedAt") or item.get("canceledAt"))

    async def discover(self):
        query = ("query($project:String!, $after:String){issues(first:50,after:$after,filter:{project:{slugId:{eq:$project}}})"
                 "{nodes{" + self.fields + "} pageInfo{hasNextPage endCursor}}}")
        cursor, seen, rows = None, set(), []
        while True:
            data = await self.native_tool({"query": query, "variables": {"project": self.scope, "after": cursor}})
            page = data["issues"]
            rows.extend(self.normalize(x) for x in page["nodes"])
            if not page["pageInfo"]["hasNextPage"]:
                return rows
            cursor = page["pageInfo"]["endCursor"]
            if not cursor or cursor in seen:
                raise ValueError("Linear pagination stalled")
            seen.add(cursor)

    async def read(self, ref):
        self.check_scope(ref)
        data = await self.native_tool({"query": "query($id:String!){issue(id:$id){" + self.fields + "}}",
                                      "variables": {"id": ref.key}})
        return self.normalize(data["issue"])


class JiraPlatform(HostedPlatform):
    tool_name, prefix = "jira_rest", "/rest/api/3/"
    fields = ["summary", "description", "project", "status", "labels", "issuelinks", "assignee", "resolutiondate"]

    def normalize(self, item):
        fields = item["fields"]
        if fields["project"]["key"] != self.scope:
            raise ValueError("Jira issue is outside the configured project")
        desc = fields.get("description") or ""
        if isinstance(desc, dict):
            def adf(node):
                return node.get("text") or " ".join(adf(n) for n in node.get("content") or [])
            desc = adf(desc)
        blockers = [l["inwardIssue"] for l in fields.get("issuelinks") or []
                    if l.get("inwardIssue") and "block" in l["type"]["inward"].lower()]
        blocked = any(i["fields"]["status"]["name"] not in self.terminal and
                      i["fields"]["status"].get("statusCategory", {}).get("key") != "done" for i in blockers)
        return self.observe(item["id"], fields["summary"], desc, fields["status"]["name"],
                            (fields.get("assignee") or {}).get("accountId"), fields.get("labels", []),
                            self.endpoint + "/browse/" + quote(item["key"], safe=""), blocked=blocked,
                            closed_at=fields.get("resolutiondate"))

    async def discover(self):
        query = {"jql": "project = " + canonical(self.scope) + " AND status in (" +
                 ",".join(canonical(s) for s in sorted(self.active | self.terminal)) + ")",
                 "fields": self.fields, "maxResults": 100}
        rows, seen = [], set()
        while True:
            result = await self.request("POST", self.prefix + "search/jql", body=query)
            rows.extend(self.normalize(x) for x in result["issues"])
            token = result.get("nextPageToken")
            if not token:
                return rows
            if token in seen:
                raise ValueError("Jira pagination stalled")
            seen.add(token)
            query["nextPageToken"] = token

    async def read(self, ref):
        self.check_scope(ref)
        raw = await self.request("GET", self.prefix + "issue/" + quote(ref.key, safe=""), {"fields": ",".join(self.fields)})
        return self.normalize(raw)


class AsanaPlatform(HostedPlatform):
    tool_name, prefix = "asana_api", "/"
    fields = "gid,name,notes,completed,completed_at,resource_subtype,assignee.gid,permalink_url,tags.name,memberships.project.gid,memberships.section.name"

    def normalize(self, item):
        membership = next((m for m in item["memberships"] if m["project"]["gid"] == self.scope), None)
        if not membership or not membership.get("section"):
            raise ValueError("Asana task is outside the registered project section")
        return self.observe(item["gid"], item["name"], item.get("notes"), membership["section"]["name"],
                            (item.get("assignee") or {}).get("gid"), [t["name"] for t in item.get("tags", [])],
                            item["permalink_url"], blocked=item.get("completed") or item.get("resource_subtype") == "section",
                            closed_at=item.get("completed_at"))

    async def discover(self):
        params = {"limit": 100, "opt_fields": self.fields}
        rows, seen = [], set()
        while True:
            data = await self.request("GET", "/projects/" + quote(self.scope, safe="") + "/tasks", params)
            rows.extend(self.normalize(x) for x in data["data"])
            page = data.get("next_page")
            if not page:
                return rows
            offset = page["offset"]
            if not offset or offset in seen:
                raise ValueError("Asana pagination stalled")
            seen.add(offset)
            params["offset"] = offset

    async def read(self, ref):
        self.check_scope(ref)
        data = await self.request("GET", "/tasks/" + quote(ref.key, safe=""), {"opt_fields": self.fields})
        return self.normalize(data["data"])


def service_platform(name, kind, raw, policy, interval):
    t = raw["tracker"]
    cfg = t.get("provider") or {}
    states = (t.get("active_states", ["Todo", "In Progress"]), t.get("terminal_states", ["Done", "Closed", "Cancelled"]))
    if policy.versioned or policy.review_enabled:
        raise ValueError(f"{kind} cannot supply versioned Issue or Review evidence")
    if kind == "memory":
        return MemoryPlatform(name, t.get("project_slug") or name, policy, interval, *states, cfg.get("tasks", []))
    if kind == "linear":
        token = t.get("api_key") or os.getenv("LINEAR_API_KEY")
        if token and t.get("project_slug"):
            return LinearPlatform(name, t["project_slug"], policy, interval, *states,
                                  t.get("endpoint") or "https://api.linear.app/graphql", headers={"Authorization": token})
    elif kind == "jira":
        base = cfg.get("base_url") or os.getenv("JIRA_BASE_URL")
        token = cfg.get("api_token") or os.getenv("JIRA_API_TOKEN")
        email = cfg.get("email") or os.getenv("JIRA_EMAIL")
        if base and token and email and cfg.get("project_key"):
            return JiraPlatform(name, cfg["project_key"], policy, interval, *states, base, auth=(email, token))
    elif kind == "asana":
        token = cfg.get("api_key") or os.getenv("ASANA_PAT")
        if token and cfg.get("project_gid"):
            return AsanaPlatform(name, str(cfg["project_gid"]), policy, interval, *states,
                                 cfg.get("endpoint") or "https://app.asana.com/api/1.0", headers={"Authorization": "Bearer " + token})
    else:
        raise ValueError("Unsupported task platform: " + kind)
    raise ValueError(f"{name}: missing {kind} scope or credentials")
