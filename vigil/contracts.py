"""Data contracts: the rules a table promises its consumers, as TOML.

Learned monitors need history; contracts work on day one and encode what
people *know* ("order_id is never null", "status is one of four values").

    [tables.orders]
    owner = "orders-team"
    freshness_hours = 26
    min_rows = 1000

    [tables.orders.columns.order_id]
    type = "BIGINT"
    not_null = true
    unique = true

    [tables.orders.columns.status]
    accepted = ["placed", "shipped", "delivered", "cancelled"]

    [tables.orders.columns.amount]
    min = 0
    max = 100000

``vigil contract init`` writes a starting contract from what the data
looks like today, so nobody types one from scratch.
"""
from __future__ import annotations

import tomllib
from dataclasses import dataclass, field

from .detect import Finding
from .profile import TableProfile, to_epoch
from .sources import Source, qi

TABLE_KEYS = {"owner", "freshness_hours", "min_rows", "columns", "description"}
COLUMN_KEYS = {"type", "not_null", "unique", "accepted", "min", "max", "description"}


@dataclass
class Contract:
    tables: dict[str, dict] = field(default_factory=dict)

    @classmethod
    def load(cls, path: str) -> "Contract":
        with open(path, "rb") as f:
            return cls.parse(tomllib.load(f))

    @classmethod
    def parse(cls, data: dict) -> "Contract":
        tables = data.get("tables", {})
        for t, spec in tables.items():
            bad = set(spec) - TABLE_KEYS
            if bad:
                raise ValueError(f"contract {t}: unknown keys {sorted(bad)}")
            for c, cs in spec.get("columns", {}).items():
                bad = set(cs) - COLUMN_KEYS
                if bad:
                    raise ValueError(f"contract {t}.{c}: unknown keys {sorted(bad)}")
        return cls(tables)

    def owner(self, table: str) -> str | None:
        return self.tables.get(table, {}).get("owner")


def check(src: Source, contract: Contract, profiles: dict[str, TableProfile],
          now: float) -> list[Finding]:
    out: list[Finding] = []

    def f(table, col, sev, msg, hint=""):
        out.append(Finding(table, col, "contract", sev, msg, hint=hint))

    for t, spec in contract.tables.items():
        p = profiles.get(t)
        if p is None:
            f(t, None, "high", f"contract table {t} does not exist")
            continue
        if "min_rows" in spec and p.rows < spec["min_rows"]:
            f(t, None, "medium", f"{t} has {p.rows:,} rows; contract says at least {spec['min_rows']:,}")
        if "freshness_hours" in spec:
            if p.freshness is None:
                f(t, None, "medium", f"{t} has a freshness SLA but no timestamp column to check it")
            elif now - p.freshness > spec["freshness_hours"] * 3600:
                f(t, p.freshness_col, "high",
                  f"{t} breaks its {spec['freshness_hours']} h freshness SLA "
                  f"(newest row {(now - p.freshness) / 3600:.1f} h old)")
        for c, cs in spec.get("columns", {}).items():
            col = p.columns.get(c)
            if col is None:
                f(t, c, "high", f"{t}.{c} is in the contract but missing from the table",
                  hint="renamed or dropped upstream: a breaking change")
                continue
            q, tq = qi(c), qi(t)
            if "type" in cs and col.type.upper() != str(cs["type"]).upper():
                f(t, c, "high", f"{t}.{c} is {col.type}; contract says {cs['type']}")
            if cs.get("not_null") and col.nulls:
                f(t, c, "high", f"{t}.{c} has {col.nulls:,} nulls; contract says never null")
            if cs.get("unique"):
                dupes = p.rows - col.nulls - col.distinct
                if dupes > 0:
                    f(t, c, "high", f"{t}.{c} has {dupes:,} duplicate values; contract says unique")
            if "accepted" in cs:
                allowed = [str(v) for v in cs["accepted"]]
                marks = ", ".join("?" * len(allowed))
                rows = src.query(f"SELECT CAST({q} AS VARCHAR), COUNT(*) FROM {tq} WHERE {q} IS NOT NULL"
                                 f" AND CAST({q} AS VARCHAR) NOT IN ({marks}) GROUP BY 1 ORDER BY 2 DESC"
                                 f" LIMIT 5", allowed) if src.dialect != "sqlite" else \
                    src.query(f"SELECT CAST({q} AS TEXT), COUNT(*) FROM {tq} WHERE {q} IS NOT NULL"
                              f" AND CAST({q} AS TEXT) NOT IN ({marks}) GROUP BY 1 ORDER BY 2 DESC"
                              f" LIMIT 5", allowed)
                if rows:
                    bad = ", ".join(f"{v!r} ×{n:,}" for v, n in rows)
                    f(t, c, "medium", f"{t}.{c} has values outside the accepted list: {bad}")
            for bound, op in (("min", "<"), ("max", ">")):
                if bound in cs:
                    n = src.query(f"SELECT COUNT(*) FROM {tq} WHERE {q} {op} ?", [cs[bound]])[0][0]
                    if n:
                        f(t, c, "medium", f"{t}.{c} has {n:,} values {op} {bound} {cs[bound]}")
    return out


def _toml_value(v) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, list):
        return "[" + ", ".join(_toml_value(x) for x in v) + "]"
    return '"' + str(v).replace("\\", "\\\\").replace('"', '\\"') + '"'


def _key(k: str) -> str:
    return k if k.replace("_", "").isalnum() else _toml_value(k)


def generate(profiles: dict[str, TableProfile], owner: str = "") -> str:
    """A starting contract from today's data. Review it before trusting it:
    it describes what *is*, and people decide what *should be*."""
    lines = ["# Generated by `vigil contract init`. Review every rule before committing it.", ""]
    for t, p in sorted(profiles.items()):
        if p.kind == "view":
            continue
        lines.append(f"[tables.{_key(t)}]")
        if owner:
            lines.append(f"owner = {_toml_value(owner)}")
        if p.rows:
            lines.append(f"min_rows = {max(1, p.rows // 2)}")
        lines.append("")
        for c in p.columns.values():
            rules = {"type": c.type}
            if p.rows and c.nulls == 0:
                rules["not_null"] = True
            if p.rows > 1 and c.nulls == 0 and c.distinct == p.rows and \
                    (c.name.endswith("id") or c.kind == "text"):
                rules["unique"] = True
            if c.kind == "text" and c.top and len(c.top) <= 10 and p.rows >= 20:
                rules["accepted"] = sorted(k for k in c.top if k != "<null>")
            if c.kind == "numeric" and c.min is not None and c.min >= 0:
                rules["min"] = 0
            lines.append(f"[tables.{_key(t)}.columns.{_key(c.name)}]")
            lines += [f"{k} = {_toml_value(v)}" for k, v in rules.items()]
            lines.append("")
    return "\n".join(lines)


__all__ = ["Contract", "check", "generate", "to_epoch"]
