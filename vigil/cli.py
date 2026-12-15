"""vigil: data observability from the command line.

    vigil scan duckdb:warehouse.duckdb                  profile, check, report (history in .vigil.duckdb)
    vigil scan sqlite:app.db --format md --fail-on high CI gate: non-zero exit on a high incident
    vigil scan files:exports/ --pulse http://127.0.0.1:8428
    vigil contract init duckdb:wh.duckdb > vigil.contract.toml
    vigil lineage duckdb:wh.duckdb                      print the graph as Mermaid
    vigil demo                                          30 synthetic days, 5 injected incidents, a scorecard

Exit codes: 0 clean (or below --fail-on), 1 incidents at/above --fail-on, 2 usage error.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

from . import contracts as ct
from . import notify, report
from .history import History
from .lineage import Lineage
from .profile import profile_all
from .scan import Scanner
from .sources import open_source

RANK = {"low": 0, "medium": 1, "high": 2}


def cmd_scan(a) -> int:
    src = open_source(a.source)
    contract = ct.Contract.load(a.contract) if a.contract else (
        ct.Contract.load("vigil.contract.toml") if os.path.exists("vigil.contract.toml") else None)
    extra = Lineage()
    if a.dbt_manifest:
        extra.add_dbt_manifest(a.dbt_manifest)
    hist = History(a.history)
    res = Scanner(src, hist, contract, extra, a.table or None, source_name=a.source,
                  exclude=a.exclude).run()
    out = report.render(res, a.format)
    if a.output:
        with open(a.output, "w", encoding="utf-8") as f:
            f.write(out)
    else:
        print(out)
    if os.environ.get("GITHUB_STEP_SUMMARY") and a.format != "md":
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(report.markdown(res) + "\n")
    if a.pulse:
        key = os.environ.get("PULSE_API_KEY", "")
        code = notify.to_pulse(res, a.pulse, key)
        print(f"[vigil] pulse: HTTP {code}", file=sys.stderr)
    if a.webhook:
        notify.to_webhook(res, a.webhook)
    hist.close()
    src.close()
    if a.fail_on and res.worst and RANK.get(res.worst, -1) >= RANK[a.fail_on]:
        return 1
    return 0


def cmd_contract_init(a) -> int:
    src = open_source(a.source)
    print(ct.generate(profile_all(src), owner=a.owner or ""))
    return 0


def cmd_lineage(a) -> int:
    src = open_source(a.source)
    tables = {t.name for t in src.tables()}
    g = Lineage.from_views(src.view_sql(), known=tables)
    if a.dbt_manifest:
        g.add_dbt_manifest(a.dbt_manifest)
    if a.format == "json":
        print(json.dumps([{"from": u, "to": d, "via": o} for u, d, o in g.edges()], indent=2))
    else:
        print(g.mermaid())
    return 0


def cmd_preflight(a) -> int:
    from . import preflight as pf
    if a.base_dir:
        base = pf.load_dir(a.base_dir)
    elif a.base_ref:
        base = pf.load_git(a.base_ref, a.models, a.repo)
    else:
        print("vigil: give --base-ref (e.g. origin/main) or --base-dir", file=sys.stderr)
        return 2
    head = pf.load_dir(a.head_dir or a.models)
    ddl = open(a.ddl, encoding="utf-8").read() if a.ddl else None
    contract = ct.Contract.load(a.contract) if a.contract else (
        ct.Contract.load("vigil.contract.toml") if os.path.exists("vigil.contract.toml") else None)
    rep = pf.compare(base, head, a.warehouse, ddl, contract, a.threshold)
    md = pf.markdown(rep)
    print(md if a.format == "md" else pf.text(rep))
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(md + "\n")
    if a.comment:
        from . import github
        repo, number = github.pr_from_env()
        action, cid = github.upsert_comment(md, repo, number, os.environ.get("GITHUB_TOKEN", ""))
        print(f"[vigil] PR comment {action} ({cid})", file=sys.stderr)
    if rep.verdict == "block" or (a.fail_on_warn and rep.verdict == "warn"):
        return 1
    return 0


def cmd_demo(a) -> int:
    from . import demo
    if a.preflight:
        from . import preflight_demo
        print(json.dumps(preflight_demo.run(), indent=2))
        return 0
    if a.seeds:
        keys = ("injected", "caught_same_day", "root_named_correctly", "clean_days",
                "incidents_on_clean_days", "total_findings", "total_incidents")
        tot = dict.fromkeys(keys, 0)
        for seed in range(1, a.seeds + 1):
            r = demo.run(days=a.days, seed=seed, verbose=False)
            for k in keys:
                tot[k] += r[k]
        print(json.dumps({"seeds": a.seeds, **tot}, indent=2))
        return 0
    print(json.dumps(demo.run(days=a.days, seed=a.seed), indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="vigil", description="Zero-config data observability")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("scan", help="profile, check and report")
    s.add_argument("source", help="duckdb:<file> | sqlite:<file> | files:<folder>")
    s.add_argument("--history", default=".vigil.duckdb", help="where learned baselines live")
    s.add_argument("--contract", help="contract TOML (default: ./vigil.contract.toml if present)")
    s.add_argument("--dbt-manifest", help="dbt target/manifest.json for extra lineage")
    s.add_argument("--table", action="append", help="only these tables (repeatable)")
    s.add_argument("--exclude", action="append", help="skip tables matching a glob, e.g. '_*' (repeatable)")
    s.add_argument("--format", choices=["text", "md", "json", "html"], default="text")
    s.add_argument("--output", "-o")
    s.add_argument("--fail-on", choices=["low", "medium", "high"])
    s.add_argument("--pulse", help="Pulse endpoint; key from PULSE_API_KEY")
    s.add_argument("--webhook", help="POST incidents here (https)")
    s.set_defaults(fn=cmd_scan)

    c = sub.add_parser("contract", help="contract tools")
    csub = c.add_subparsers(dest="sub", required=True)
    ci = csub.add_parser("init", help="write a starting contract from today's data")
    ci.add_argument("source")
    ci.add_argument("--owner")
    ci.set_defaults(fn=cmd_contract_init)

    lg = sub.add_parser("lineage", help="print the lineage graph")
    lg.add_argument("source")
    lg.add_argument("--dbt-manifest")
    lg.add_argument("--format", choices=["mermaid", "json"], default="mermaid")
    lg.set_defaults(fn=cmd_lineage)

    pf = sub.add_parser("preflight", help="check a SQL change before merge")
    pf.add_argument("--models", default="models", help="folder of .sql models (the PR's version)")
    pf.add_argument("--base-ref", help="git ref to compare against, e.g. origin/main")
    pf.add_argument("--base-dir", help="or: a folder holding the old models")
    pf.add_argument("--head-dir", help="override the new-models folder (default: --models)")
    pf.add_argument("--repo", default=".")
    pf.add_argument("--warehouse", help="DuckDB file with source tables (read-only); enables data diff")
    pf.add_argument("--ddl", help="SQL file of CREATE TABLEs for sources (schema-only check)")
    pf.add_argument("--contract", help="Vigil contract TOML")
    pf.add_argument("--threshold", type=float, default=0.01, help="data change to report (0.01 = 1%%)")
    pf.add_argument("--format", choices=["text", "md"], default="text")
    pf.add_argument("--comment", action="store_true", help="post/update the PR comment (GitHub Actions)")
    pf.add_argument("--fail-on-warn", action="store_true")
    pf.set_defaults(fn=cmd_preflight)

    d = sub.add_parser("demo", help="30 synthetic days with 5 injected incidents")
    d.add_argument("--days", type=int, default=30)
    d.add_argument("--seed", type=int, default=11)
    d.add_argument("--preflight", action="store_true", help="the 6-pull-request preflight demo")
    d.add_argument("--seeds", type=int, help="robustness run: score seeds 1..N and total them")
    d.set_defaults(fn=cmd_demo)

    try:
        a = p.parse_args(argv)
        return a.fn(a)
    except (ValueError, FileNotFoundError, RuntimeError) as e:
        print(f"vigil: {e}", file=sys.stderr)
        return 2
