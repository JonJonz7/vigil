import json
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import duckdb
import pytest

from vigil import cli, github
from vigil import contracts as ct
from vigil import preflight as pf
from vigil import preflight_demo

DDL = """CREATE TABLE raw_orders (order_id BIGINT, customer_id BIGINT, amount DOUBLE, status VARCHAR);
CREATE TABLE raw_customers (customer_id BIGINT, country VARCHAR);"""
BASE = {"stg": "select o.order_id, o.amount, c.country from {{ source('s','raw_orders') }} o "
               "left join {{ source('s','raw_customers') }} c using (customer_id)",
        "fct": "select country, sum(amount) as revenue from {{ ref('stg') }} group by 1"}


def test_render_resolves_dbt_refs_and_rejects_other_jinja():
    assert pf.render("{{ config(materialized='view') }} select * from {{ ref('a') }};") == 'select * from "a"'
    assert pf.render("select * from {{ source('x', 'raw') }}") == 'select * from "raw"'
    with pytest.raises(ValueError, match="dbt compile"):
        pf.render("select {% if x %}1{% endif %}")


def test_schema_only_mode_finds_indirect_break():
    head = dict(BASE, stg=BASE["stg"].replace("o.amount", "o.amount as order_amount"))
    r = pf.compare(BASE, head, ddl=DDL)
    assert r.verdict == "block" and not r.data_checked
    fct = r.changes["fct"]
    assert fct.status == "unchanged" and fct.broken and fct.indirect
    assert "amount" in r.changes["stg"].removed and "order_amount" in r.changes["stg"].added


def test_cascade_reports_root_not_every_symptom_error():
    models = {"a": "select order_id from raw_orders", "b": "select * from a", "c": "select * from b"}
    head = dict(models, a="select nope from raw_orders")
    r = pf.compare(models, head, ddl=DDL)
    assert r.changes["c"].broken_root == "a"
    msgs = [f.message for f in r.findings]
    assert any("`c` would fail to build because `a` breaks first" in m for m in msgs)


def test_removed_model_still_read_blocks_and_unread_warns():
    models = {"a": "select order_id from raw_orders", "b": "select * from a", "z": "select 1 as x"}
    r = pf.compare(models, {"a": models["a"], "b": models["b"]}, ddl=DDL)
    assert r.verdict == "warn"  # z had no readers
    r = pf.compare(models, {"b": models["b"], "z": models["z"]}, ddl=DDL)
    assert r.verdict == "block" and any("`a` removed; still read by b" in f.message for f in r.findings)


def test_identical_and_cosmetic_changes_pass():
    r = pf.compare(BASE, dict(BASE), ddl=DDL)
    assert r.verdict == "pass" and r.findings == []
    md = pf.markdown(r)
    assert md.startswith(pf.MARKER) and "PASS" in md


def test_cycle_is_an_error():
    with pytest.raises(ValueError, match="cycle"):
        pf.build({"a": "select * from b", "b": "select * from a"}, ddl=DDL)


def test_contract_schema_rules_need_no_data():
    c = ct.Contract.parse({"tables": {"stg": {"columns": {"order_id": {"type": "BIGINT"},
                                                          "amount": {"type": "DOUBLE"}}}}})
    head = dict(BASE, stg=BASE["stg"].replace("o.order_id", "cast(o.order_id as varchar) as order_id"))
    r = pf.compare(BASE, head, ddl=DDL, contract=c)
    assert any(f.level == "block" and "must be BIGINT" in f.message for f in r.findings)


def test_data_diff_with_warehouse(tmp_path):
    wh = str(tmp_path / "w.duckdb")
    con = duckdb.connect(wh)
    con.execute(DDL)
    con.execute("INSERT INTO raw_orders SELECT i, i % 5, 10.0, CASE WHEN i % 10 = 0 THEN 'cancelled' ELSE 'ok' END "
                "FROM range(100) r(i); INSERT INTO raw_customers SELECT i, 'US' FROM range(5) r(i)")
    con.close()
    head = dict(BASE, stg=BASE["stg"] + " where o.status <> 'cancelled'")
    r = pf.compare(BASE, head, warehouse=wh)
    assert r.data_checked and r.verdict == "warn"
    fct = [f.message for f in r.findings if f.model == "fct"][0]
    assert "SQL unchanged" in fct and "sum(revenue) 1,000.00 → 900.00 (-10.0%)" in fct
    stg = [f.message for f in r.findings if f.model == "stg"][0]
    assert "rows 100 → 90" in stg and "order_id" not in stg  # ids are never summed
    # the warehouse was attached read-only
    assert duckdb.connect(wh).execute("SELECT count(*) FROM raw_orders").fetchone()[0] == 100


def test_load_from_git_ref(tmp_path):
    repo = tmp_path / "r"
    (repo / "models").mkdir(parents=True)
    run = lambda *a: subprocess.run(["git", "-C", str(repo), *a], check=True, capture_output=True)
    run("init", "-q")
    run("config", "user.email", "t@example.test")
    run("config", "user.name", "t")
    (repo / "models" / "a.sql").write_text("select 1 as x")
    run("add", ".")
    run("commit", "-qm", "base")
    (repo / "models" / "a.sql").write_text("select 2 as y")
    assert pf.load_git("HEAD", "models", str(repo)) == {"a": "select 1 as x"}
    assert pf.load_dir(str(repo / "models")) == {"a": "select 2 as y"}


class FakeGitHub(BaseHTTPRequestHandler):
    comments: list = []
    calls: list = []

    def _send(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        type(self).calls.append(("GET", self.path, self.headers.get("Authorization")))
        self._send(200, self.comments if "page=1" in self.path else [])

    def _body(self):
        return json.loads(self.rfile.read(int(self.headers["Content-Length"])))

    def do_POST(self):
        body = self._body()
        type(self).calls.append(("POST", self.path, body))
        self.comments.append({"id": 99, "body": body["body"]})
        self._send(201, {"id": 99})

    def do_PATCH(self):
        type(self).calls.append(("PATCH", self.path, self._body()))
        self._send(200, {"id": 7})

    def log_message(self, *a):
        pass


@pytest.fixture
def gh():
    h = type("G", (FakeGitHub,), {"comments": [{"id": 1, "body": "nice PR"}], "calls": []})
    srv = ThreadingHTTPServer(("127.0.0.1", 0), h)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}", h
    srv.shutdown()


def test_sticky_comment_created_then_updated(gh):
    api, h = gh
    assert github.upsert_comment(pf.MARKER + " v1", "o/r", 5, "tok\n", api) == ("created", 99)
    assert h.calls[0][2] == "Bearer tok"
    h.comments[-1]["id"] = 7
    assert github.upsert_comment(pf.MARKER + " v2", "o/r", 5, "tok", api) == ("updated", 7)
    assert h.calls[-1] == ("PATCH", "/repos/o/r/issues/comments/7", {"body": pf.MARKER + " v2"})


def test_pr_from_env(tmp_path, monkeypatch):
    ev = tmp_path / "event.json"
    ev.write_text(json.dumps({"pull_request": {"number": 12}}))
    monkeypatch.setenv("GITHUB_REPOSITORY", "o/r")
    monkeypatch.setenv("GITHUB_EVENT_PATH", str(ev))
    assert github.pr_from_env() == ("o/r", 12)
    ev.write_text(json.dumps({"ref": "main"}))
    with pytest.raises(github.GitHubError):
        github.pr_from_env()


def test_cli_preflight_exit_codes(tmp_path, capsys):
    base, head = tmp_path / "base", tmp_path / "head"
    for d, m in ((base, BASE), (head, dict(BASE, stg=BASE["stg"].replace("o.amount", "o.amount as amt")))):
        d.mkdir()
        for k, v in m.items():
            (d / f"{k}.sql").write_text(v)
    ddl = tmp_path / "s.sql"
    ddl.write_text(DDL)
    assert cli.main(["preflight", "--base-dir", str(base), "--models", str(head), "--ddl", str(ddl),
                     "--format", "md"]) == 1
    assert "BLOCK" in capsys.readouterr().out
    assert cli.main(["preflight", "--base-dir", str(base), "--models", str(base), "--ddl", str(ddl)]) == 0
    assert cli.main(["preflight", "--models", str(base)]) == 2


def test_preflight_demo_scorecard():
    r = preflight_demo.run(verbose=False)
    assert r["correct"] == r["prs"] == 6
