"""Profile history: every scan appends one snapshot, monitors learn from it.

Stored long and narrow (run, table, column, metric, value) so a new
metric never needs a migration, plus a schema table and a category
distribution table. Lives in its own DuckDB file next to your project,
never inside the warehouse being watched.
"""
from __future__ import annotations

from collections import defaultdict

import duckdb

from .profile import TableProfile

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (run_ts DOUBLE PRIMARY KEY, source VARCHAR, tables INTEGER);
CREATE TABLE IF NOT EXISTS metrics (run_ts DOUBLE, tbl VARCHAR, col VARCHAR, metric VARCHAR, value DOUBLE);
CREATE TABLE IF NOT EXISTS schemas (run_ts DOUBLE, tbl VARCHAR, col VARCHAR, type VARCHAR, pos INTEGER);
CREATE TABLE IF NOT EXISTS dists (run_ts DOUBLE, tbl VARCHAR, col VARCHAR, value VARCHAR, frac DOUBLE,
                                  scope VARCHAR DEFAULT 'table');
CREATE TABLE IF NOT EXISTS findings (run_ts DOUBLE, tbl VARCHAR, col VARCHAR, monitor VARCHAR,
                                     severity VARCHAR, message VARCHAR, incident VARCHAR);
"""


def flatten_batch(b: TableProfile) -> list[tuple[str, str, float]]:
    """Metrics of the newest batch only, prefixed batch_ (see detect.py)."""
    out = [("", "batch_rows", float(b.rows))]
    for c in b.columns.values():
        out.append((c.name, "batch_null_rate", c.null_rate(b.rows)))
        if c.kind == "numeric" and c.mean is not None:
            out.append((c.name, "batch_mean", c.mean))
    return out


def flatten(p: TableProfile) -> list[tuple[str, str, float]]:
    """(column, metric, value); table-level metrics use column ''."""
    out = [("", "rows", float(p.rows))]
    if p.freshness is not None:
        out.append(("", "freshness", p.freshness))
    for c in p.columns.values():
        out.append((c.name, "null_rate", c.null_rate(p.rows)))
        out.append((c.name, "distinct", float(c.distinct)))
        out.append((c.name, "unique", 1.0 if p.rows and c.distinct == p.rows - c.nulls
                    and c.nulls == 0 else 0.0))
        for m in ("min", "max", "mean", "std"):
            v = getattr(c, m)
            if v is not None and c.kind == "numeric":
                out.append((c.name, m, v))
    return out


class History:
    def __init__(self, path: str = ":memory:"):
        self.con = duckdb.connect(path)
        self.con.execute(SCHEMA)

    def record(self, run_ts: float, source: str, profiles: dict[str, TableProfile],
               batches: dict[str, TableProfile] | None = None) -> None:
        m, s, d = [], [], []
        for t, p in profiles.items():
            m += [(run_ts, t, col, met, val) for col, met, val in flatten(p)]
            s += [(run_ts, t, c.name, c.type, i) for i, c in enumerate(p.columns.values())]
            d += [(run_ts, t, c.name, v, f, "table") for c in p.columns.values()
                  for v, f in c.top.items()]
        for t, b in (batches or {}).items():
            m += [(run_ts, t, col, met, val) for col, met, val in flatten_batch(b)]
            d += [(run_ts, t, c.name, v, f, "batch") for c in b.columns.values()
                  for v, f in c.top.items()]
        c = self.con
        c.execute("BEGIN")
        c.execute("INSERT OR REPLACE INTO runs VALUES (?, ?, ?)", [run_ts, source, len(profiles)])
        for table, rows in (("metrics", m), ("schemas", s), ("dists", d)):
            if rows:
                c.executemany(f"INSERT INTO {table} VALUES ({', '.join('?' * len(rows[0]))})", rows)
        c.execute("COMMIT")

    def record_findings(self, run_ts: float, findings) -> None:
        rows = [(run_ts, f.table, f.column or "", f.monitor, f.severity, f.message,
                 f.incident or "") for f in findings]
        if rows:
            self.con.executemany("INSERT INTO findings VALUES (?, ?, ?, ?, ?, ?, ?)", rows)

    def runs_before(self, run_ts: float, limit: int = 60) -> list[float]:
        return [r[0] for r in self.con.execute(
            "SELECT run_ts FROM runs WHERE run_ts < ? ORDER BY run_ts DESC LIMIT ?",
            [run_ts, limit]).fetchall()][::-1]

    def series(self, before: float, limit: int = 60) -> dict[tuple[str, str, str], list[tuple[float, float]]]:
        """(table, column, metric) -> [(run_ts, value), ...] oldest first, for runs before `before`."""
        runs = self.runs_before(before, limit)
        out: dict = defaultdict(list)
        if not runs:
            return out
        rows = self.con.execute(
            "SELECT tbl, col, metric, run_ts, value FROM metrics WHERE run_ts >= ? AND run_ts < ?"
            " ORDER BY run_ts", [runs[0], before]).fetchall()
        for t, c, m, ts, v in rows:
            out[(t, c, m)].append((ts, v))
        return out

    def schema_at(self, run_ts: float) -> dict[str, dict[str, str]]:
        out: dict = defaultdict(dict)
        for t, c, ty in self.con.execute(
                "SELECT tbl, col, type FROM schemas WHERE run_ts = ? ORDER BY pos", [run_ts]).fetchall():
            out[t][c] = ty
        return out

    def dist_at(self, run_ts: float, scope: str = "table") -> dict[tuple[str, str], dict[str, float]]:
        out: dict = defaultdict(dict)
        for t, c, v, f in self.con.execute(
                "SELECT tbl, col, value, frac FROM dists WHERE run_ts = ? AND scope = ?",
                [run_ts, scope]).fetchall():
            out[(t, c)][v] = f
        return out

    def recent_findings(self, limit: int = 200) -> list[dict]:
        rows = self.con.execute(
            "SELECT run_ts, tbl, col, monitor, severity, message, incident FROM findings"
            " ORDER BY run_ts DESC LIMIT ?", [limit]).fetchall()
        return [dict(zip(("run_ts", "table", "column", "monitor", "severity", "message",
                          "incident"), r)) for r in rows]

    def close(self) -> None:
        self.con.close()
