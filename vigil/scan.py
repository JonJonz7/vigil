"""One scan, start to finish: profile → contracts → monitors → incidents → record.

    from vigil.scan import Scanner
    result = Scanner(open_source("duckdb:wh.duckdb"), History("vigil.duckdb")).run()

``now`` is injectable so tests and the demo can replay 30 days in a second.
"""
from __future__ import annotations

import fnmatch
import time
from dataclasses import dataclass, field

from . import contracts as ct
from .detect import Detector, Finding
from .history import History
from .incidents import Incident, group
from .lineage import Lineage
from .profile import TableProfile, batch_bound, profile_table
from .sources import qi
from .sources import Source


@dataclass
class ScanResult:
    now: float
    profiles: dict[str, TableProfile]
    findings: list[Finding]
    incidents: list[Incident]
    notices: list[Finding]
    learning: list[str]
    lineage: Lineage
    seconds: float
    stats: dict = field(default_factory=dict)

    @property
    def worst(self) -> str | None:
        sev = [i.severity for i in self.incidents]
        for s in ("high", "medium"):
            if s in sev:
                return s
        return "low" if self.notices else None


class Scanner:
    def __init__(self, src: Source, history: History, contract: ct.Contract | None = None,
                 lineage: Lineage | None = None, include: list[str] | None = None,
                 freshness: dict[str, str] | None = None, source_name: str = "source",
                 exclude: list[str] | None = None):
        self.src, self.h = src, history
        self.contract = contract or ct.Contract()
        self.extra_lineage = lineage
        self.include, self.freshness, self.source_name = include, freshness, source_name
        self.exclude = exclude or []

    def build_lineage(self, tables: set[str]) -> Lineage:
        g = Lineage.from_views(self.src.view_sql(), known=tables)
        if self.extra_lineage:
            for u, d, o in self.extra_lineage.edges():
                g.add(u, d, o)
        return g

    def _batches(self, profiles: dict[str, TableProfile], now: float) -> dict[str, TableProfile]:
        """Profile only rows newer than the freshness value the last scan saw."""
        series = self.h.series(now, limit=1)
        out = {}
        for t, p in profiles.items():
            prev = series.get((t, "", "freshness"))
            if not p.freshness_col or not prev or p.freshness is None or p.freshness <= prev[-1][1]:
                continue
            try:
                out[t] = profile_table(self.src, t, p.kind, p.freshness_col,
                                       where=f"{qi(p.freshness_col)} > ?",
                                       params=[batch_bound(self.src, prev[-1][1])])
            except Exception:
                continue  # batch profile is an extra: never fail the scan over it
        return out

    def run(self, now: float | None = None, record: bool = True) -> ScanResult:
        now = time.time() if now is None else now
        t0 = time.perf_counter()
        profiles, broken = {}, []
        for t in self.src.tables():
            if self.include and t.name not in self.include:
                continue
            if any(fnmatch.fnmatchcase(t.name, pat) for pat in self.exclude):
                continue
            try:
                profiles[t.name] = profile_table(self.src, t.name, t.kind,
                                                 (self.freshness or {}).get(t.name))
            except Exception as e:  # a view that no longer binds is itself the finding
                err = str(e).splitlines()[0][:200]
                broken.append(Finding(t.name, None, "broken", "high",
                                      f"{t.name} can't be queried: {err}",
                                      hint="an upstream column or table it selects was renamed or "
                                           "dropped"))
        batches = self._batches(profiles, now)
        lineage = self.build_lineage(set(profiles) | {f.table for f in broken})
        det = Detector(self.h, now)
        findings = broken + det.run(profiles, batches, {f.table for f in broken})
        findings += ct.check(self.src, self.contract, profiles, now)
        owners = {t: s["owner"] for t, s in self.contract.tables.items() if s.get("owner")}
        incidents, notices = group(findings, lineage, owners)
        if record:
            self.h.record(now, self.source_name, profiles, batches)
            self.h.record_findings(now, findings)
        stats = {"tables": len(profiles), "columns": sum(len(p.columns) for p in profiles.values()),
                 "rows": sum(p.rows for p in profiles.values()), "findings": len(findings)}
        return ScanResult(now, profiles, findings, incidents, notices, det.learning, lineage,
                          time.perf_counter() - t0, stats)
