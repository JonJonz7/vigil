"""Preflight: catch breaking data changes in the pull request, before merge.

Vigil's scans find bad data *after* it lands. Preflight moves the check
left, to code review. Given the SQL models before and after a change, it

1. **builds both versions** as views on top of the same source tables
   (a real warehouse file, opened read-only, or an empty-schema copy), in
   dependency order, so DuckDB's binder decides what breaks: no guessing;
2. **diffs every model's output schema** (columns added, removed, retyped);
3. **finds indirect impact**: models whose SQL didn't change but that now
   fail to build, or whose columns changed because something upstream did;
4. **checks Vigil contracts** against the new version (schema rules always;
   data rules too when there is data);
5. **diffs the data** when there is data: row counts and column totals,
   base vs head, so "this filter drops 12% of revenue" is visible in review;
6. returns a verdict (pass / warn / block) and a Markdown PR comment.

Models are a folder of ``.sql`` files, one SELECT per file, named after the
model. dbt-style ``{{ ref('x') }}`` / ``{{ source('s', 't') }}`` are
resolved; other Jinja is out of scope (run ``dbt compile`` and point
Preflight at ``target/compiled`` instead).
"""
from __future__ import annotations

import re
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

import duckdb

from . import contracts as ct
from .lineage import tables_in_sql
from .profile import profile_table
from .sources import DuckDBSource, qi

MARKER = "<!-- vigil-preflight -->"
_REF = re.compile(r"\{\{\s*ref\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}")
_SOURCE = re.compile(r"\{\{\s*source\(\s*['\"][^'\"]+['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}")
_CONFIG = re.compile(r"\{\{\s*config\(.*?\)\s*\}\}", re.S)
_JINJA_LEFT = re.compile(r"\{\{|\{%")
NUMERIC = re.compile(r"INT|DOUBLE|FLOAT|DECIMAL|REAL|NUMERIC|HUGEINT", re.I)
KEYLIKE = re.compile(r"(^id$|_id$|_sk$|_key$)", re.I)  # summing ids means nothing


# -- loading models ------------------------------------------------------------

def render(sql: str) -> str:
    sql = _CONFIG.sub("", sql)
    sql = _REF.sub(lambda m: qi(m[1]), sql)
    sql = _SOURCE.sub(lambda m: qi(m[1]), sql)
    if _JINJA_LEFT.search(sql):
        raise ValueError("unsupported Jinja; run `dbt compile` and use target/compiled")
    return sql.strip().rstrip(";")


def load_dir(folder: str) -> dict[str, str]:
    root = Path(folder)
    return {p.stem: p.read_text(encoding="utf-8") for p in sorted(root.rglob("*.sql"))}


def load_git(ref: str, folder: str, repo: str = ".") -> dict[str, str]:
    """Model files as they are at a git ref (e.g. origin/main)."""
    names = subprocess.run(["git", "-C", repo, "ls-tree", "-r", "--name-only", ref, "--", folder],
                           capture_output=True, text=True, check=True).stdout.split()
    out = {}
    for n in names:
        if n.endswith(".sql"):
            out[Path(n).stem] = subprocess.run(["git", "-C", repo, "show", f"{ref}:{n}"],
                                               capture_output=True, text=True, check=True).stdout
    return out


# -- building one version ------------------------------------------------------

@dataclass
class Build:
    con: duckdb.DuckDBPyConnection
    schemas: dict[str, dict[str, str]]       # model -> {column: type}
    errors: dict[str, str]                    # model -> why it didn't build
    blocked_by: dict[str, str]                # model -> upstream model that broke first
    deps: dict[str, set[str]]
    sources: set[str]


def _order(models: dict[str, str], deps: dict[str, set[str]]) -> list[str]:
    seen, out, stack = set(), [], set()

    def visit(m):
        if m in seen:
            return
        if m in stack:
            raise ValueError(f"model cycle through {m}")
        stack.add(m)
        for d in sorted(deps[m]):
            if d in models:
                visit(d)
        stack.discard(m)
        seen.add(m)
        out.append(m)

    for m in sorted(models):
        visit(m)
    return out


def build(models: dict[str, str], warehouse: str | None = None, ddl: str | None = None) -> Build:
    """Create every model as a view, upstream first. Source tables come from
    ``warehouse`` (attached read-only, real data) or ``ddl`` (schema only)."""
    con = duckdb.connect()
    con.execute("SET enable_progress_bar = false")
    sources: set[str] = set()
    if warehouse:
        con.execute(f"ATTACH '{warehouse.replace(chr(39), chr(39) * 2)}' AS wh (READ_ONLY)")
        for (t,) in con.execute("SELECT table_name FROM information_schema.tables "
                                "WHERE table_catalog = 'wh' AND table_schema = 'main'").fetchall():
            if t not in models:
                con.execute(f"CREATE VIEW {qi(t)} AS SELECT * FROM wh.main.{qi(t)}")
                sources.add(t)
    if ddl:
        con.execute(ddl)
        sources |= {t for (t,) in con.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'").fetchall()}
    rendered, deps = {}, {}
    parser = duckdb.connect()
    for m, sql in models.items():
        rendered[m] = render(sql)
        deps[m] = tables_in_sql(rendered[m], parser)
    schemas, errors, blocked = {}, {}, {}
    for m in _order(models, deps):
        bad = sorted(d for d in deps[m] if d in errors)
        if bad:
            errors[m] = f"upstream model {bad[0]} failed"
            blocked[m] = blocked.get(bad[0], bad[0])
            continue
        try:
            con.execute(f"CREATE VIEW {qi(m)} AS {rendered[m]}")
            schemas[m] = dict(con.execute(
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_schema = 'main' AND table_name = ? ORDER BY ordinal_position",
                [m]).fetchall())
        except duckdb.Error as e:
            errors[m] = str(e).splitlines()[0][:300]
    return Build(con, schemas, errors, blocked, deps, sources)


# -- comparing two versions ---------------------------------------------------

@dataclass
class ModelChange:
    model: str
    status: str                 # added | removed | modified | unchanged
    sql_changed: bool
    removed: list[str] = field(default_factory=list)
    added: list[str] = field(default_factory=list)
    retyped: list[tuple[str, str, str]] = field(default_factory=list)
    broken: str | None = None   # error in head (and it built in base)
    broken_root: str | None = None
    data: dict = field(default_factory=dict)

    @property
    def schema_changed(self) -> bool:
        return bool(self.removed or self.added or self.retyped)

    @property
    def indirect(self) -> bool:
        return not self.sql_changed and (self.schema_changed or bool(self.broken) or bool(self.data.get("flag")))


@dataclass
class Finding:
    level: str      # block | warn | info
    model: str
    message: str


@dataclass
class Report:
    changes: dict[str, ModelChange]
    findings: list[Finding]
    data_checked: bool

    @property
    def verdict(self) -> str:
        levels = {f.level for f in self.findings}
        return "block" if "block" in levels else "warn" if "warn" in levels else "pass"


def _data_diff(base: Build, head: Build, model: str, threshold: float) -> dict:
    """Row count and per-numeric-column totals, base vs head."""
    def stats(b: Build) -> dict:
        cols = [c for c, t in b.schemas[model].items()
                if NUMERIC.search(t) and not KEYLIKE.search(c)][:20]
        exprs = ["COUNT(*)"] + [f"SUM({qi(c)})" for c in cols] + \
                [f"COUNT(*) - COUNT({qi(c)})" for c in b.schemas[model]]
        row = b.con.execute(f"SELECT {', '.join(exprs)} FROM {qi(model)}").fetchone()
        n = len(cols)
        return {"rows": row[0], "sums": dict(zip(cols, row[1:1 + n])),
                "nulls": dict(zip(b.schemas[model], row[1 + n:]))}
    b, h = stats(base), stats(head)
    out = {"rows": (b["rows"], h["rows"]), "sums": {}, "nulls": {}, "flag": False}

    def pct(x, y):
        if not x:
            return None if not y else float("inf")
        return (y - x) / abs(x)
    p = pct(b["rows"], h["rows"])
    if p is not None and abs(p) >= threshold:
        out["flag"] = True
    for c in set(b["sums"]) & set(h["sums"]):
        x, y = b["sums"][c], h["sums"][c]
        p = pct(float(x or 0), float(y or 0))
        if p is not None and abs(p) >= threshold:
            out["sums"][c] = (x, y, p)
            out["flag"] = True
    for c in set(b["nulls"]) & set(h["nulls"]):
        if h["nulls"][c] > b["nulls"][c] and h["rows"]:
            jump = h["nulls"][c] / h["rows"] - (b["nulls"][c] / b["rows"] if b["rows"] else 0)
            if jump >= 0.01:
                out["nulls"][c] = (b["nulls"][c], h["nulls"][c])
                out["flag"] = True
    return out


def compare(base_models: dict[str, str], head_models: dict[str, str], warehouse: str | None = None,
            ddl: str | None = None, contract: ct.Contract | None = None,
            data_threshold: float = 0.01) -> Report:
    base = build(base_models, warehouse, ddl)
    head = build(head_models, warehouse, ddl)
    changes: dict[str, ModelChange] = {}
    findings: list[Finding] = []
    for m in sorted(set(base_models) | set(head_models)):
        if m not in head_models:
            changes[m] = ModelChange(m, "removed", True)
            continue
        if m not in base_models:
            changes[m] = ModelChange(m, "added", True)
            if m in head.errors and m not in head.blocked_by:
                changes[m].broken = head.errors[m]
            continue
        sql_changed = render(base_models[m]) != render(head_models[m])
        c = ModelChange(m, "modified" if sql_changed else "unchanged", sql_changed)
        bs, hs = base.schemas.get(m), head.schemas.get(m)
        if bs is not None and hs is None:
            c.broken = head.errors.get(m, "failed to build")
            c.broken_root = head.blocked_by.get(m)
        elif bs is not None and hs is not None:
            c.removed = [x for x in bs if x not in hs]
            c.added = [x for x in hs if x not in bs]
            c.retyped = [(x, bs[x], hs[x]) for x in bs if x in hs and bs[x] != hs[x]]
            if warehouse:
                c.data = _data_diff(base, head, m, data_threshold)
        changes[m] = c

    # who reads a removed model
    for m, c in changes.items():
        if c.status == "removed":
            readers = sorted(x for x, d in head.deps.items() if m in d)
            lvl = "block" if readers else "warn"
            findings.append(Finding(lvl, m, f"model `{m}` removed"
                                    + (f"; still read by {', '.join(readers)}" if readers else "")))

    for m, c in changes.items():
        if c.broken:
            if c.broken_root:
                findings.append(Finding("block", m, f"`{m}` would fail to build because "
                                        f"`{c.broken_root}` breaks first"))
            else:
                how = "this change" if c.sql_changed else "an upstream change"
                findings.append(Finding("block", m, f"`{m}` would fail to build after {how}: {c.broken}"))
        readers = sorted(x for x, d in head.deps.items() if m in d)
        if c.removed:
            lvl = "warn"
            findings.append(Finding(lvl, m, f"`{m}` drops column(s) {', '.join(c.removed)}"
                                    + (f"; read by {', '.join(readers)}" if readers else "")))
        for col, a, b in c.retyped:
            findings.append(Finding("warn", m, f"`{m}.{col}` changes type {a} → {b}"))
        if c.added and not c.removed:
            findings.append(Finding("info", m, f"`{m}` adds column(s) {', '.join(c.added)}"))
        d = c.data
        if d.get("flag"):
            parts = []
            r0, r1 = d["rows"]
            if r0 != r1:
                parts.append(f"rows {r0:,} → {r1:,} ({(r1 - r0) / r0:+.1%})" if r0 else f"rows 0 → {r1:,}")
            for col, (x, y, p) in sorted(d["sums"].items()):
                parts.append(f"sum({col}) {x:,.2f} → {y:,.2f} ({p:+.1%})")
            for col, (x, y) in sorted(d["nulls"].items()):
                parts.append(f"nulls in {col} {x:,} → {y:,}")
            tag = " (SQL unchanged; caused upstream)" if not c.sql_changed else ""
            findings.append(Finding("warn", m, f"`{m}` data changes{tag}: " + "; ".join(parts)))

    if contract:
        findings += _contract_findings(head, contract, warehouse is not None)
    order = {"block": 0, "warn": 1, "info": 2}
    findings.sort(key=lambda f: (order[f.level], f.model))
    return Report(changes, findings, warehouse is not None)


def _contract_findings(head: Build, contract: ct.Contract, with_data: bool) -> list[Finding]:
    out = []
    for t, spec in contract.tables.items():
        if t in head.sources:
            continue  # sources are Vigil scan's job; preflight guards models
        schema = head.schemas.get(t)
        if schema is None:
            if t in head.errors:
                out.append(Finding("block", t, f"contract on `{t}` can't be checked: model fails to build"))
            continue
        for col, cs in spec.get("columns", {}).items():
            if col not in schema:
                out.append(Finding("block", t, f"contract: `{t}.{col}` is required but the change removes it"))
            elif "type" in cs and schema[col].upper() != str(cs["type"]).upper():
                out.append(Finding("block", t, f"contract: `{t}.{col}` must be {cs['type']}, "
                                               f"change makes it {schema[col]}"))
        if with_data:
            # data rules (not_null, unique, accepted, min/max, min_rows) on the
            # head build; schema rules were handled above, so strip them here
            cols = {c: {k: v for k, v in cs.items() if k != "type"}
                    for c, cs in spec.get("columns", {}).items() if c in schema}
            data_spec = {k: v for k, v in spec.items() if k in ("min_rows",)}
            data_spec["columns"] = {c: cs for c, cs in cols.items() if cs}
            src = DuckDBSource(con=head.con)
            prof = {t: profile_table(src, t, "view")}
            for f in ct.check(src, ct.Contract({t: data_spec}), prof, 0):
                out.append(Finding("block" if f.severity == "high" else "warn", t,
                                   f"contract: {f.message}"))
    return out


# -- rendering ------------------------------------------------------------------

ICON = {"pass": "PASS", "warn": "WARN", "block": "BLOCK"}


def markdown(r: Report) -> str:
    changed = [c for c in r.changes.values() if c.sql_changed]
    indirect = [c for c in r.changes.values() if c.indirect]
    lines = [MARKER, f"### Vigil preflight: {ICON[r.verdict]}", "",
             f"{len(changed)} model(s) changed in this PR, {len(indirect)} more affected downstream"
             + ("; data compared against the warehouse." if r.data_checked else "; schema-only check (no data).")]
    for level, title in (("block", "Blocking"), ("warn", "Review"), ("info", "FYI")):
        fs = [f for f in r.findings if f.level == level]
        if fs:
            lines += ["", f"**{title}**", ""] + [f"- {f.message}" for f in fs]
    if indirect:
        lines += ["", "<details><summary>Models affected without being edited</summary>", ""]
        lines += [f"- `{c.model}`" for c in indirect] + ["", "</details>"]
    if r.verdict == "pass" and not r.findings:
        lines += ["", "No schema, contract or data impact found."]
    return "\n".join(lines)


def text(r: Report) -> str:
    out = [f"preflight: {r.verdict.upper()}"]
    out += [f"  [{f.level:<5}] {f.message}" for f in r.findings]
    return "\n".join(out)
