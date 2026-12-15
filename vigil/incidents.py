"""Turn a pile of findings into a few incidents, each with a root cause.

When a raw table stops loading, every view built on it goes stale too.
Ten alerts for one broken load is how alert fatigue starts. Vigil walks
the lineage graph instead:

* A table whose findings have **no upstream table with findings** is a
  root. Its findings are the likely cause.
* Findings on tables **downstream** of a root are symptoms. They're
  grouped under that root's incident instead of paging on their own.
* The **blast radius** is every table downstream of the root, including
  ones that look fine *yet* (a stale view has no "wrong" values; it just
  stopped changing).

Low-severity findings (a new column) never open an incident on their own.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass, field

from .detect import SEVERITY_ORDER, Finding
from .lineage import Lineage


@dataclass
class Incident:
    id: str
    root: str
    severity: str
    causes: list[Finding]
    symptoms: list[Finding] = field(default_factory=list)
    blast_radius: list[str] = field(default_factory=list)
    owner: str | None = None

    @property
    def title(self) -> str:
        lead = self.causes[0]
        n = len(self.blast_radius)
        tail = f"; {n} downstream table{'s' if n != 1 else ''} affected" if n else ""
        return f"{self.root}: {lead.message}{tail}"

    @property
    def likely_cause(self) -> str:
        return next((f.hint for f in self.causes if f.hint), "")


def _max_sev(fs: list[Finding]) -> str:
    return max((f.severity for f in fs), key=SEVERITY_ORDER.__getitem__)


def group(findings: list[Finding], lineage: Lineage, owners: dict[str, str] | None = None
          ) -> tuple[list[Incident], list[Finding]]:
    """Returns (incidents, notices). Notices = low findings not explained by an incident."""
    owners = owners or {}
    serious = [f for f in findings if f.severity != "low"]
    by_table: dict[str, list[Finding]] = {}
    for f in serious:
        by_table.setdefault(f.table, []).append(f)

    def depth(t: str) -> int:
        return len(lineage.ancestors(t))

    roots = {t for t in by_table if not (lineage.ancestors(t) & by_table.keys())}
    incidents: dict[str, Incident] = {}
    for r in sorted(roots, key=lambda t: (depth(t), t)):
        iid = hashlib.sha1(("|".join(sorted(f.key() for f in by_table[r]))).encode()).hexdigest()[:8]
        incidents[r] = Incident(iid, r, _max_sev(by_table[r]), by_table[r],
                                blast_radius=sorted(lineage.descendants(r)), owner=owners.get(r))
        for f in by_table[r]:
            f.incident = iid
    for t, fs in by_table.items():
        if t in roots:
            continue
        # attach to the most-upstream root this table depends on
        candidates = sorted(lineage.ancestors(t) & roots, key=lambda r: (depth(r), r))
        inc = incidents[candidates[0]]
        inc.symptoms.extend(fs)
        inc.severity = _max_sev(inc.causes + inc.symptoms)
        for f in fs:
            f.incident = inc.id
    explained = {t for inc in incidents.values() for t in [inc.root, *inc.blast_radius]}
    notices = [f for f in findings if f.severity == "low" and f.table not in explained]
    ordered = sorted(incidents.values(), key=lambda i: (-SEVERITY_ORDER[i.severity], i.root))
    return ordered, notices
