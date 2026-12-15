"""Monitors: compare this scan's profile with what history says is normal.

No thresholds to configure. Each monitor learns its baseline from past
scans with *robust* statistics (median and MAD, not mean and stddev), so
one bad day in the history doesn't widen the band and hide the next one.

| monitor      | fires when                                                    |
|--------------|---------------------------------------------------------------|
| schema       | a column disappears or changes type (added = low)             |
| freshness    | newest row is older than the table's learned update cadence   |
| volume       | rows added this load are far from the usual load size,        |
|              | or a normally-growing table shrank                            |
| nulls        | a column's null rate jumps (≥5 points and robustly unusual)   |
| distribution | a numeric mean moves far from normal (units bugs show here)   |
| uniqueness   | a column that was always unique now has duplicates            |
| categories   | the mix of values shifts (PSI) or a big new value appears     |

A monitor stays quiet until it has ``MIN_HISTORY`` scans to learn from,
and says so ("learning") instead of guessing. Contracts (contracts.py)
cover day one.
"""
from __future__ import annotations

import math
import statistics
from dataclasses import dataclass, field

from .history import History
from .profile import TableProfile, to_epoch

MIN_HISTORY = 5
SEVERITY_ORDER = {"low": 0, "medium": 1, "high": 2}


@dataclass
class Finding:
    table: str
    column: str | None
    monitor: str
    severity: str
    message: str
    observed: float | None = None
    expected: float | None = None
    hint: str = ""
    incident: str | None = None
    extra: dict = field(default_factory=dict)

    def key(self) -> str:
        return f"{self.table}.{self.column or '*'}:{self.monitor}"


def robust(values: list[float], floor: float = 0.0) -> tuple[float, float]:
    """Median and a MAD-based scale (≈ stddev for normal data), never zero.

    ``floor`` stops a perfectly regular history (MAD = 0) from turning a
    tiny wobble into a huge z-score."""
    med = statistics.median(values)
    mad = statistics.median(abs(v - med) for v in values) * 1.4826
    return med, max(mad, abs(med) * 0.02, floor, 1e-9)


def zscore(x: float, values: list[float], floor: float = 0.0) -> tuple[float, float, float]:
    med, scale = robust(values, floor)
    return (x - med) / scale, med, scale


def severity_for(z: float, medium: float = 4, high: float = 8) -> str | None:
    a = abs(z)
    return "high" if a >= high else "medium" if a >= medium else None


def units_hint(observed: float, expected: float) -> str:
    if not expected or not observed:
        return ""
    r = observed / expected
    for factor, label in ((100, "×100: dollars→cents?"), (0.01, "÷100: cents→dollars?"),
                          (1000, "×1000: seconds→milliseconds or kg→g?"),
                          (0.001, "÷1000: milliseconds→seconds?")):
        if abs(r / factor - 1) < 0.15:
            return f"ratio ≈ {label} Looks like a units change upstream."
    return ""


def chi2_quantile(df: int, z: float = 3.72) -> float:
    """Wilson–Hilferty approximation of a chi-square quantile (z=3.72 ≈ 99.99%)."""
    df = max(df, 1)
    return df * (1 - 2 / (9 * df) + z * (2 / (9 * df)) ** 0.5) ** 3


def psi(prev: dict[str, float], cur: dict[str, float]) -> float:
    """Population Stability Index. Above 0.25 is the usual 'shifted' line."""
    keys = set(prev) | set(cur)
    eps = 1e-4
    return sum((cur.get(k, 0) + eps - prev.get(k, 0) - eps) *
               math.log((cur.get(k, 0) + eps) / (prev.get(k, 0) + eps)) for k in keys)


class Detector:
    def __init__(self, history: History, now: float, min_history: int = MIN_HISTORY):
        self.h, self.now, self.min_history = history, now, min_history
        self.learning: list[str] = []

    def run(self, profiles: dict[str, TableProfile],
            batches: dict[str, TableProfile] | None = None,
            unreadable: set[str] | None = None) -> list[Finding]:
        """``batches`` = profiles of only the rows that arrived since the last
        scan. Column monitors prefer them: 70% nulls in today's 60 new rows
        is a crisis, but in a 1,500-row table it's a 3-point blip."""
        self.batches = batches or {}
        series = self.h.series(self.now)
        runs = self.h.runs_before(self.now)
        prev_schema = self.h.schema_at(runs[-1]) if runs else {}
        prev_dist = self.h.dist_at(runs[-1]) if runs else {}
        out: list[Finding] = []
        # a view that exists but won't bind is reported as "broken", not "gone"
        for t in sorted(set(prev_schema) - set(profiles) - (unreadable or set())):
            out.append(Finding(t, None, "schema", "high", f"table {t} disappeared",
                               hint="dropped or renamed upstream; every downstream query will fail"))
        for name, p in profiles.items():
            out += self._schema(p, prev_schema.get(name))
            hist = {k[1:]: v for k, v in series.items() if k[0] == name}
            if len(hist.get(("", "rows"), [])) < self.min_history:
                self.learning.append(name)
                continue
            out += self._freshness(p, hist)
            out += self._volume(p, hist)
            out += self._columns(p, hist)
            out += self._categories(p, prev_dist)
        out.sort(key=lambda f: (-SEVERITY_ORDER[f.severity], f.table, f.column or ""))
        return out

    # -- monitors ----------------------------------------------------------
    def _schema(self, p: TableProfile, prev: dict[str, str] | None) -> list[Finding]:
        if not prev:
            return []
        cur = p.schema
        out = []
        for c in prev.keys() - cur.keys():
            out.append(Finding(p.table, c, "schema", "high", f"column {p.table}.{c} was removed",
                               hint="renamed or dropped upstream; queries selecting it now fail"))
        for c in cur.keys() & prev.keys():
            if cur[c] != prev[c]:
                out.append(Finding(p.table, c, "schema", "high",
                                   f"{p.table}.{c} changed type {prev[c]} → {cur[c]}",
                                   hint="type changes break joins and casts downstream"))
        for c in sorted(cur.keys() - prev.keys()):
            out.append(Finding(p.table, c, "schema", "low", f"new column {p.table}.{c} ({cur[c]})"))
        return out

    def _freshness(self, p: TableProfile, hist) -> list[Finding]:
        if p.freshness is None:
            return []
        values = [v for _, v in hist.get(("", "freshness"), [])] + [p.freshness]
        changes = sorted(set(values))
        gaps = [b - a for a, b in zip(changes, changes[1:]) if b > a]
        if len(gaps) < 3:
            return []
        cadence = statistics.median(gaps)
        lag = self.now - p.freshness
        limit = 1.5 * cadence + 300
        if lag <= limit:
            return []
        sev = "high" if lag > 3 * cadence else "medium"
        return [Finding(p.table, p.freshness_col, "freshness", sev,
                        f"{p.table} is stale: newest row {_dur(lag)} old, usually updates every "
                        f"{_dur(cadence)}", observed=lag, expected=cadence,
                        hint="the load that feeds this table didn't run or failed")]

    def _volume(self, p: TableProfile, hist) -> list[Finding]:
        pts = hist[("", "rows")]
        rows = [v for _, v in pts]
        deltas = [b - a for a, b in zip(rows, rows[1:])]
        if len(deltas) < self.min_history - 1:
            return []
        cur = p.rows - rows[-1]
        # A missed scan (or a view that was broken for a day) means this delta
        # spans several intervals: scale it back to one before comparing.
        gaps = [b[0] - a[0] for a, b in zip(pts, pts[1:])]
        span = (self.now - pts[-1][0]) / statistics.median(gaps) if gaps else 1
        if span >= 1.5:
            cur = cur / round(span)
        med = statistics.median(deltas)
        if med > 0 and cur < 0:
            return [Finding(p.table, None, "volume", "high",
                            f"{p.table} shrank by {int(-cur):,} rows; it normally grows ~{med:,.0f}/load",
                            observed=cur, expected=med, hint="rows deleted, a truncate-and-reload "
                            "that failed halfway, or a filter bug")]
        if med == 0 and all(d == 0 for d in deltas):
            return []  # static table: nothing to learn about load size
        # counts are noisy by nature: a load of ~n rows wobbles by about sqrt(n)
        z, med, _ = zscore(cur, deltas, floor=max(1.0, abs(statistics.median(deltas)) ** 0.5))
        sev = severity_for(z)
        if not sev or abs(cur - med) < max(3, 0.1 * abs(med)):
            return []
        word = "fewer" if cur < med else "more"
        hint = ("partial load or an upstream filter dropping rows" if cur < med
                else "duplicate load or a fan-out join")
        if cur == 0:
            hint, sev = "no new rows at all: the load ran but brought nothing", "high"
        return [Finding(p.table, None, "volume", sev,
                        f"{p.table} got {int(cur):,} new rows; usually ~{med:,.0f} ({word} than normal)",
                        observed=cur, expected=med, hint=hint, extra={"z": round(z, 1)})]

    def _pick(self, p: TableProfile, hist, col: str, metric: str):
        """(current value, history, scope, standard error) preferring the newest
        batch. The standard error (std/√n) floors the z-score scale: a 6-row
        batch's mean is noisy no matter how calm its history looks."""
        b = self.batches.get(p.table)
        bh = [v for _, v in hist.get((col, f"batch_{metric}"), [])]
        if b is not None and col in b.columns and b.rows and len(bh) >= self.min_history:
            bc = b.columns[col]
            cur = bc.null_rate(b.rows) if metric == "null_rate" else bc.mean
            if cur is not None:
                return cur, bh, "newest batch", (bc.std or 0) / b.rows ** 0.5
        c = p.columns[col]
        cur = c.null_rate(p.rows) if metric == "null_rate" else c.mean
        se = (c.std or 0) / p.rows ** 0.5 if p.rows else 0
        return cur, [v for _, v in hist.get((col, metric), [])], "table", se

    def _columns(self, p: TableProfile, hist) -> list[Finding]:
        out = []
        for c in p.columns.values():
            cur, nr_hist, scope, _ = self._pick(p, hist, c.name, "null_rate")
            if len(nr_hist) >= self.min_history:
                med, scale = robust(nr_hist)
                jump = cur - med
                if jump >= 0.05 and jump >= 4 * scale:
                    sev = "high" if jump >= 0.25 or cur >= 0.99 else "medium"
                    out.append(Finding(p.table, c.name, "nulls", sev,
                                       f"{p.table}.{c.name} is {cur:.0%} null in the {scope}; "
                                       f"normally {med:.0%}",
                                       observed=cur, expected=med,
                                       hint="field stopped being populated upstream (renamed? "
                                            "new source without it?)"))
            uniq = [v for _, v in hist.get((c.name, "unique"), [])]
            if len(uniq) >= self.min_history and all(u == 1 for u in uniq) and p.rows \
                    and c.distinct < p.rows - c.nulls:
                dupes = p.rows - c.nulls - c.distinct
                out.append(Finding(p.table, c.name, "uniqueness", "high",
                                   f"{p.table}.{c.name} was always unique; now {dupes:,} duplicate values",
                                   observed=dupes, expected=0,
                                   hint="a load ran twice or a join fanned out; totals downstream "
                                        "will be overstated"))
            if c.kind == "numeric" and c.mean is not None:
                mean, means, scope, se = self._pick(p, hist, c.name, "mean")
                if len(means) >= self.min_history and mean is not None:
                    z, med, _ = zscore(mean, means, floor=se)
                    sev = severity_for(z, 6, 12)
                    if sev and abs(mean - med) >= 0.1 * abs(med):
                        hint = units_hint(mean, med) or "upstream logic or source change"
                        out.append(Finding(p.table, c.name, "distribution", sev,
                                           f"{p.table}.{c.name} average is {mean:,.2f} in the {scope}; "
                                           f"normally ~{med:,.2f}", observed=mean, expected=med,
                                           hint=hint, extra={"z": round(z, 1)}))
        return out

    def _categories(self, p: TableProfile, prev_dist) -> list[Finding]:
        """Newest batch's value mix vs the table's mix at the last scan.

        Against a large reference, PSI on an n-row sample behaves like
        χ²(k-1)/n under pure noise, so the line is that distribution's
        99.99th percentile, never below the textbook 0.25. A 60-row batch over
        6 values needs PSI > 0.44 to count as a shift; a 10k-row batch 0.25."""
        out = []
        b = self.batches.get(p.table)
        for c in p.columns.values():
            prev, top, n = prev_dist.get((p.table, c.name)), c.top, p.rows
            if b is not None and c.name in b.columns and b.columns[c.name].top:
                top, n = b.columns[c.name].top, b.rows
            if not prev or not top or not n:
                continue
            if all(to_epoch(k) is not None for k in top if k != "<null>"):
                continue  # timestamps stored as text: a "new value" every load is normal
            new = {k: v for k, v in top.items() if k not in prev and v >= 0.05 and v * n >= 5}
            score = psi(prev, top)
            line = max(0.25, chi2_quantile(len(set(prev) | set(top)) - 1) / n)
            if new:
                k, v = max(new.items(), key=lambda kv: kv[1])
                out.append(Finding(p.table, c.name, "categories", "medium",
                                   f"{p.table}.{c.name} has a new value {k!r} in {v:.0%} of rows",
                                   observed=v, expected=0,
                                   hint="new code upstream; check mappings and CASE statements"))
            elif score > line and c.distinct > 2:
                out.append(Finding(p.table, c.name, "categories", "medium",
                                   f"{p.table}.{c.name} value mix shifted (PSI {score:.2f}, "
                                   f"noise line {line:.2f})", observed=score, expected=line))
        return out


def _dur(seconds: float) -> str:
    s = abs(seconds)
    if s < 120:
        return f"{s:.0f}s"
    if s < 7200:
        return f"{s / 60:.0f} min"
    if s < 172800:
        return f"{s / 3600:.1f} h"
    return f"{s / 86400:.1f} d"
