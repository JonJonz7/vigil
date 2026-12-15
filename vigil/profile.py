"""Profile a table in one pass: the facts every monitor is built on.

For each table: row count, schema, and freshness (newest value of its
timestamp column). For each column: null fraction, distinct count, and
for numbers min / max / mean / stddev. Low-cardinality text columns also
get their value distribution, so a new or vanished category shows up.

All column aggregates come from ONE ``SELECT`` per table, so profiling
a 30-column table costs one scan, not 30.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

from .sources import Column, Source, qi

FRESHNESS_PREFERENCE = ("updated_at", "loaded_at", "_loaded_at", "ingested_at", "created_at",
                        "event_ts", "ts", "timestamp", "date")
MAX_CATEGORIES = 50
TOP_K = 20


def to_epoch(v) -> float | None:
    if v is None:
        return None
    if isinstance(v, datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        return v.timestamp()
    if isinstance(v, date):
        return datetime(v.year, v.month, v.day, tzinfo=timezone.utc).timestamp()
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        try:
            return to_epoch(datetime.fromisoformat(v.replace("Z", "+00:00")))
        except ValueError:
            return None
    return None


@dataclass
class ColumnProfile:
    name: str
    type: str
    kind: str
    nulls: int = 0
    distinct: int = 0
    min: float | None = None
    max: float | None = None
    mean: float | None = None
    std: float | None = None
    top: dict[str, float] = field(default_factory=dict)  # value -> fraction of rows

    def null_rate(self, rows: int) -> float:
        return self.nulls / rows if rows else 0.0


@dataclass
class TableProfile:
    table: str
    kind: str
    rows: int
    columns: dict[str, ColumnProfile]
    freshness_col: str | None = None
    freshness: float | None = None  # epoch seconds of newest row

    @property
    def schema(self) -> dict[str, str]:
        return {c.name: c.type for c in self.columns.values()}

    @property
    def schema_hash(self) -> str:
        return hashlib.sha256(repr(sorted(self.schema.items())).encode()).hexdigest()[:12]


def pick_freshness(cols: list[Column], override: str | None = None) -> str | None:
    if override:
        return override
    temporal = [c.name for c in cols if c.kind == "temporal"]
    for pref in FRESHNESS_PREFERENCE:
        if pref in temporal:
            return pref
    return temporal[0] if temporal else None


def profile_table(src: Source, table: str, kind: str = "table",
                  freshness_col: str | None = None, where: str | None = None,
                  params: list | None = None) -> TableProfile:
    """Profile the whole table, or only rows matching ``where`` (the newest
    batch). ``where`` is built by Vigil, never from user text; values go in
    ``params``."""
    cols = src.columns(table)
    cond = f" WHERE {where}" if where else ""
    params = params or []
    exprs = ["COUNT(*)"]
    for c in cols:
        q = qi(c.name)
        exprs += [f"COUNT({q})", f"COUNT(DISTINCT {q})"]
        if c.kind == "numeric":
            exprs += [f"MIN({q})", f"MAX({q})", f"AVG({q})", f"AVG({q} * {q})"]
        elif c.kind == "temporal":
            exprs += [f"MAX({q})"]
    row = src.query(f"SELECT {', '.join(exprs)} FROM {qi(table)}{cond}", params)[0]
    total = int(row[0])
    i = 1
    profiles: dict[str, ColumnProfile] = {}
    fcol = pick_freshness(cols, freshness_col)
    newest = None
    for c in cols:
        nonnull, distinct = int(row[i]), int(row[i + 1])
        i += 2
        p = ColumnProfile(c.name, c.type, c.kind, nulls=total - nonnull, distinct=distinct)
        if c.kind == "numeric":
            mn, mx, mean, sq = row[i:i + 4]
            i += 4
            p.min, p.max = _f(mn), _f(mx)
            p.mean = _f(mean)
            if p.mean is not None and sq is not None:
                p.std = max(0.0, float(sq) - p.mean ** 2) ** 0.5
        elif c.kind == "temporal":
            p.max = to_epoch(row[i])
            i += 1
            if c.name == fcol:
                newest = p.max
        if c.kind == "text" and 0 < distinct <= MAX_CATEGORIES and total:
            cast = "TEXT" if src.dialect == "sqlite" else "VARCHAR"
            top = src.query(f"SELECT CAST({qi(c.name)} AS {cast}), COUNT(*) FROM {qi(table)}{cond}"
                            f" GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT {TOP_K}", params)
            p.top = {("<null>" if v is None else str(v)): n / total for v, n in top}
        profiles[c.name] = p
    return TableProfile(table, kind, total, profiles, fcol, newest)


def batch_bound(src: Source, epoch: float):
    """The value to compare a timestamp column against, in the source's terms."""
    dt = datetime.fromtimestamp(epoch, timezone.utc).replace(tzinfo=None)
    return dt.isoformat(sep=" ") if src.dialect == "sqlite" else dt


def _f(v) -> float | None:
    try:
        return None if v is None else float(v)
    except (TypeError, ValueError):
        return None


def profile_all(src: Source, include: list[str] | None = None,
                freshness: dict[str, str] | None = None) -> dict[str, TableProfile]:
    out = {}
    for t in src.tables():
        if include and t.name not in include:
            continue
        out[t.name] = profile_table(src, t.name, t.kind, (freshness or {}).get(t.name))
    return out
