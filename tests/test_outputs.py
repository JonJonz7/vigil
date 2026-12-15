import gzip
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import duckdb
import pytest

from vigil import cli, demo, notify, report
from vigil.history import History
from vigil.scan import Scanner
from vigil.sources import DuckDBSource


def broken_result():
    con = duckdb.connect()
    con.execute("CREATE TABLE raw AS SELECT 1 AS id, 'x' AS name; "
                "CREATE VIEW \"<script>alert(1)</script>\" AS SELECT name FROM raw")
    sc = Scanner(DuckDBSource(con=con), History())
    sc.run(now=1_000_000)
    con.execute("ALTER TABLE raw RENAME COLUMN name TO full_name")
    return sc.run(now=1_086_400)


def test_reports_render_and_escape():
    r = broken_result()
    t = report.text(r)
    assert "incident" in t and "cause" in t and "symptom" in t
    md = report.markdown(r)
    assert md.startswith("### Vigil data check: 1 incident(s)") and "| high | `raw` |" in md
    h = report.html_page(r)
    assert "<script>alert(1)</script>" not in h and "&lt;script&gt;" in h
    d = json.loads(report.render(r, "json"))
    assert d["worst"] == "high" and d["incidents"][0]["root"] == "raw"
    assert d["lineage"] == [{"from": "raw", "to": "<script>alert(1)</script>", "via": "view-sql"}]


class Sink(BaseHTTPRequestHandler):
    bodies: list = []

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        if self.headers.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
        type(self).bodies.append((self.path, dict(self.headers), json.loads(raw)))
        self.send_response(202)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *a):
        pass


@pytest.fixture
def sink():
    h = type("S", (Sink,), {"bodies": []})
    srv = ThreadingHTTPServer(("127.0.0.1", 0), h)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}", h
    srv.shutdown()


def test_pulse_export_shape(sink):
    url, h = sink
    r = broken_result()
    assert notify.to_pulse(r, url, "key\n") == 202
    path, headers, body = h.bodies[0]
    assert path == "/v1/metrics" and headers["X-Pulse-Key"] == "key"
    assert body["resource"] == {"service": "vigil"}
    names = {m["name"] for m in body["metrics"]}
    assert {"vigil.table.rows", "vigil.incidents", "vigil.scan.seconds"} <= names
    high = [m for m in body["metrics"] if m["name"] == "vigil.incidents" and m["tags"]["severity"] == "high"]
    assert high[0]["value"] == 1


def test_webhook(sink):
    url, h = sink
    with pytest.raises(ValueError):
        notify.to_webhook(broken_result(), "http://example.com/hook")
    assert notify.to_webhook(broken_result(), url + "/hook") == 202
    assert "1 data incident" in h.bodies[0][2]["text"]


def test_cli_scan_exit_codes_contract_init_and_lineage(tmp_path, capsys):
    db = tmp_path / "w.duckdb"
    c = duckdb.connect(str(db))
    c.execute("CREATE TABLE orders AS SELECT i AS order_id, i * 1.0 AS amount FROM range(30) r(i);"
              "CREATE VIEW big AS SELECT * FROM orders WHERE amount > 10")
    c.close()
    hist = str(tmp_path / "h.duckdb")
    assert cli.main(["scan", f"duckdb:{db}", "--history", hist, "--fail-on", "high"]) == 0
    capsys.readouterr()
    assert cli.main(["contract", "init", f"duckdb:{db}"]) == 0
    toml = capsys.readouterr().out
    assert "[tables.orders.columns.order_id]" in toml
    contract = tmp_path / "c.toml"
    contract.write_text(toml.replace("min_rows = 15", "min_rows = 1000"))
    assert cli.main(["scan", f"duckdb:{db}", "--history", hist, "--contract", str(contract),
                     "--fail-on", "high"]) == 0  # min_rows breach is medium
    assert cli.main(["scan", f"duckdb:{db}", "--history", hist, "--contract", str(contract),
                     "--fail-on", "medium", "--format", "md", "-o", str(tmp_path / "r.md")]) == 1
    assert "orders" in (tmp_path / "r.md").read_text()
    assert cli.main(["lineage", f"duckdb:{db}"]) == 0
    assert "-->" in capsys.readouterr().out
    assert cli.main(["scan", "bogus:x"]) == 2


def test_demo_scorecard():
    s = demo.run(verbose=False)
    assert s["caught_same_day"] == 5 and s["root_named_correctly"] == 5
    assert s["incidents_on_clean_days"] == 0
    assert s["total_incidents"] < s["total_findings"] / 3  # grouping cuts alert volume
