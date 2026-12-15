"""Render a ScanResult as terminal text, Markdown, JSON or a one-file HTML page.

Markdown is the CI format: ``vigil scan --format md >> $GITHUB_STEP_SUMMARY``
puts the incident list on the pull request's checks page.
"""
from __future__ import annotations

import html
import json
from datetime import datetime, timezone

from .scan import ScanResult

SEV_MARK = {"high": "HIGH", "medium": "MED ", "low": "low "}


def _ts(t: float) -> str:
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


def to_dict(r: ScanResult) -> dict:
    def fd(f):
        return {"table": f.table, "column": f.column, "monitor": f.monitor, "severity": f.severity,
                "message": f.message, "observed": f.observed, "expected": f.expected,
                "hint": f.hint, "incident": f.incident, **({"extra": f.extra} if f.extra else {})}
    return {
        "scanned_at": r.now, "seconds": round(r.seconds, 3), "stats": r.stats, "worst": r.worst,
        "incidents": [{"id": i.id, "root": i.root, "severity": i.severity, "title": i.title,
                       "owner": i.owner, "likely_cause": i.likely_cause,
                       "blast_radius": i.blast_radius, "causes": [fd(f) for f in i.causes],
                       "symptoms": [fd(f) for f in i.symptoms]} for i in r.incidents],
        "notices": [fd(f) for f in r.notices],
        "learning": r.learning,
        "lineage": [{"from": u, "to": d, "via": o} for u, d, o in r.lineage.edges()],
        "tables": {t: {"rows": p.rows, "freshness": p.freshness, "schema_hash": p.schema_hash}
                   for t, p in r.profiles.items()},
    }


def text(r: ScanResult) -> str:
    s = r.stats
    out = [f"vigil scan  {_ts(r.now)}  {s['tables']} tables · {s['columns']} columns · "
           f"{s['rows']:,} rows · {r.seconds:.2f}s"]
    if not r.incidents and not r.notices:
        out.append("  all clear")
    for i in r.incidents:
        out.append("")
        out.append(f"[{SEV_MARK[i.severity]}] incident {i.id}  {i.title}")
        if i.owner:
            out.append(f"       owner: {i.owner}")
        if i.likely_cause:
            out.append(f"       likely cause: {i.likely_cause}")
        for f in i.causes:
            out.append(f"       cause    {f.monitor:<12} {f.message}")
        for f in i.symptoms:
            out.append(f"       symptom  {f.monitor:<12} {f.message}")
        if i.blast_radius:
            out.append(f"       blast radius: {', '.join(i.blast_radius)}")
    for f in r.notices:
        out.append(f"[low ] {f.monitor:<12} {f.message}")
    if r.learning:
        out.append(f"\nlearning baselines (need more scans): {', '.join(sorted(r.learning))}")
    return "\n".join(out)


def markdown(r: ScanResult) -> str:
    s = r.stats
    out = [f"### Vigil data check: {'all clear' if not r.incidents else f'{len(r.incidents)} incident(s)'}",
           f"{s['tables']} tables, {s['rows']:,} rows scanned at {_ts(r.now)} in {r.seconds:.2f}s.", ""]
    if r.incidents:
        out += ["| Severity | Root table | What happened | Downstream impact | Likely cause |",
                "|---|---|---|---|---|"]
        for i in r.incidents:
            msg = i.causes[0].message.replace("|", "\\|")
            impact = ", ".join(i.blast_radius) or "none"
            out.append(f"| {i.severity} | `{i.root}` | {msg} | {impact} | {i.likely_cause or '-'} |")
        for i in r.incidents:
            if i.symptoms:
                out.append("")
                out.append(f"<details><summary>{len(i.symptoms)} symptom(s) grouped under "
                           f"<code>{i.root}</code></summary>\n")
                out += [f"- `{f.table}` {f.monitor}: {f.message}" for f in i.symptoms]
                out.append("\n</details>")
    if r.notices:
        out += ["", "**Notices:** " + "; ".join(f.message for f in r.notices)]
    return "\n".join(out)


def html_page(r: ScanResult) -> str:
    e = html.escape
    rows = []
    for i in r.incidents:
        items = "".join(f"<li><b>{e(f.monitor)}</b> {e(f.message)}</li>" for f in i.causes + i.symptoms)
        rows.append(f"<section class='inc {e(i.severity)}'><h2>{e(i.severity.upper())} · {e(i.root)}</h2>"
                    f"<p>{e(i.title)}</p><p class='cause'>Likely cause: {e(i.likely_cause or '-')}</p>"
                    f"<ul>{items}</ul><p class='br'>Blast radius: {e(', '.join(i.blast_radius) or 'none')}"
                    f"</p></section>")
    tables = "".join(
        f"<tr><td>{e(t)}</td><td>{p.rows:,}</td><td>{e(_ts(p.freshness)) if p.freshness else '-'}</td>"
        f"<td>{len(p.columns)}</td></tr>" for t, p in sorted(r.profiles.items()))
    return f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><title>Vigil report</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<style>body{{font:14px/1.5 -apple-system,Segoe UI,sans-serif;max-width:960px;margin:24px auto;padding:0 16px;color:#1d2433}}
.inc{{border:1px solid #d9dde5;border-left:5px solid #9aa3b2;border-radius:8px;padding:8px 14px;margin:12px 0}}
.inc.high{{border-left-color:#d64545}}.inc.medium{{border-left-color:#d99a2b}}h2{{font-size:15px;margin:6px 0}}
.cause{{color:#5a6475}}.br{{font-size:13px;color:#5a6475}}table{{border-collapse:collapse;width:100%}}
td,th{{border-bottom:1px solid #e6e9ef;padding:5px 8px;text-align:left}}</style></head><body>
<h1>Vigil report</h1><p>{r.stats['tables']} tables · {r.stats['rows']:,} rows · scanned {e(_ts(r.now))} ·
{len(r.incidents)} incident(s)</p>{''.join(rows) or '<p>All clear.</p>'}
<h2>Tables</h2><table><tr><th>table</th><th>rows</th><th>newest row</th><th>columns</th></tr>{tables}</table>
</body></html>"""


def render(r: ScanResult, fmt: str) -> str:
    if fmt == "json":
        return json.dumps(to_dict(r), indent=2, default=str)
    if fmt == "md":
        return markdown(r)
    if fmt == "html":
        return html_page(r)
    return text(r)
