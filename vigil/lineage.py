"""Lineage: which tables feed which, read from the SQL itself.

Three ways in, merged into one graph:

1. **Views in the warehouse.** Each view's SQL is parsed by DuckDB's own
   parser (``json_serialize_sql``) and every ``BASE_TABLE`` reference in
   the syntax tree is an upstream edge. CTE names are subtracted, so
   ``WITH t AS (...) SELECT * FROM t`` isn't mistaken for a table called t.
   A real parser beats regex: subqueries, joins and quoted names just work.
2. **dbt.** ``manifest.json`` ``depends_on.nodes`` (models, sources, seeds).
3. **Declared edges** in vigil.toml for anything else (Python jobs, ELT tools).

The graph answers two questions an incident needs: *what is upstream of
this problem* (root cause) and *what is downstream of it* (blast radius).
"""
from __future__ import annotations

import json
import re
from collections import defaultdict, deque

import duckdb

_CREATE_VIEW = re.compile(r"(?is)^\s*CREATE\s+(OR\s+REPLACE\s+)?(TEMP\w*\s+)?VIEW\s+.+?\s+AS\s+")


def _walk(node, tables: set, ctes: set) -> None:
    if isinstance(node, dict):
        if node.get("type") == "BASE_TABLE" and node.get("table_name"):
            tables.add(node["table_name"])
        cte_map = node.get("cte_map")
        if isinstance(cte_map, dict):
            for entry in cte_map.get("map", []):
                if entry.get("key"):
                    ctes.add(entry["key"])
        for v in node.values():
            _walk(v, tables, ctes)
    elif isinstance(node, list):
        for v in node:
            _walk(v, tables, ctes)


_FROM_RE = re.compile(r'(?i)\b(?:from|join)\s+("?[A-Za-z_][\w.]*"?)')


def tables_in_sql(sql: str, parser: duckdb.DuckDBPyConnection | None = None) -> set[str]:
    """Base tables a SELECT (or CREATE VIEW ... AS SELECT) reads from."""
    body = _CREATE_VIEW.sub("", sql, count=1).strip().rstrip(";")
    con = parser or duckdb.connect()
    try:
        tree = json.loads(con.execute("SELECT json_serialize_sql(?)", [body]).fetchone()[0])
    except duckdb.Error:
        tree = {"error": True}
    if tree.get("error"):  # dialect DuckDB can't parse (rare): regex fallback, flagged in docs
        found = {m.strip('"').split(".")[-1] for m in _FROM_RE.findall(body)}
        ctes = set(re.findall(r'(?i)\b([A-Za-z_]\w*)\s+as\s*\(', body))
        return found - ctes
    tables, ctes = set(), set()
    _walk(tree, tables, ctes)
    return tables - ctes


class Lineage:
    def __init__(self):
        self.up: dict[str, set[str]] = defaultdict(set)
        self.down: dict[str, set[str]] = defaultdict(set)
        self.origin: dict[tuple[str, str], str] = {}

    def add(self, upstream: str, downstream: str, origin: str = "declared") -> None:
        if upstream == downstream:
            return
        self.up[downstream].add(upstream)
        self.down[upstream].add(downstream)
        self.origin[(upstream, downstream)] = origin

    @classmethod
    def from_views(cls, views: dict[str, str], known: set[str] | None = None) -> "Lineage":
        g = cls()
        parser = duckdb.connect()
        for view, sql in views.items():
            for t in tables_in_sql(sql, parser):
                if known is None or t in known:
                    g.add(t, view, "view-sql")
        return g

    def add_dbt_manifest(self, path: str) -> None:
        with open(path, encoding="utf-8") as f:
            m = json.load(f)
        names = {}
        for uid, node in {**m.get("nodes", {}), **m.get("sources", {})}.items():
            names[uid] = node.get("alias") or node.get("identifier") or node.get("name")
        for uid, node in m.get("nodes", {}).items():
            if node.get("resource_type") not in ("model", "snapshot", "seed"):
                continue
            for dep in node.get("depends_on", {}).get("nodes", []):
                if dep in names:
                    self.add(names[dep], names[uid], "dbt")

    def ancestors(self, t: str) -> set[str]:
        return self._reach(t, self.up)

    def descendants(self, t: str) -> set[str]:
        return self._reach(t, self.down)

    @staticmethod
    def _reach(start: str, edges) -> set[str]:
        seen, q = set(), deque([start])
        while q:
            for n in edges.get(q.popleft(), ()):
                if n not in seen and n != start:
                    seen.add(n)
                    q.append(n)
        return seen

    def nodes(self) -> set[str]:
        return set(self.up) | set(self.down)

    def edges(self) -> list[tuple[str, str, str]]:
        return sorted((u, d, o) for (u, d), o in self.origin.items())

    def mermaid(self) -> str:
        lines = ["flowchart LR"]
        ids = {n: f"n{i}" for i, n in enumerate(sorted(self.nodes()))}
        for n, i in ids.items():
            lines.append(f'  {i}["{n}"]')
        for u, d, _ in self.edges():
            lines.append(f"  {ids[u]} --> {ids[d]}")
        return "\n".join(lines)
