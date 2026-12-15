import json
import sqlite3
import time
from datetime import datetime, timedelta

import duckdb
import pytest

from vigil import contracts as ct
from vigil.detect import Detector, chi2_quantile, psi, robust, units_hint
from vigil.history import History
from vigil.incidents import group
from vigil.lineage import Lineage, tables_in_sql
from vigil.profile import profile_table, to_epoch
from vigil.scan import Scanner
from vigil.sources import DuckDBSource, FilesSource, SQLiteSource, open_source

DAY = 86400.0
T0 = datetime(2026, 1, 1, 6)


def mk(con_sql: str) -> DuckDBSource:
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute(con_sql)
    return DuckDBSource(con=con)


# -- sources -----------------------------------------------------------------

def test_duckdb_file_is_opened_read_only(tmp_path):
    p = str(tmp_path / "w.duckdb")
    c = duckdb.connect(p)
    c.execute("CREATE TABLE t AS SELECT 1 AS x")
    c.close()
    src = open_source(f"duckdb:{p}")
    with pytest.raises(duckdb.Error):
        src.query("INSERT INTO t VALUES (2)")
    assert src.query("SELECT count(*) FROM t") == [(1,)]


def test_sqlite_source_is_read_only_and_lists_views(tmp_path):
    p = str(tmp_path / "a.db")
    c = sqlite3.connect(p)
    c.executescript("CREATE TABLE a(id INTEGER, created_at TEXT); INSERT INTO a VALUES (1, '2026-01-01 00:00:00');"
                    "CREATE VIEW v AS SELECT * FROM a;")
    c.commit(); c.close()
    src = SQLiteSource(p)
    assert [(t.name, t.kind) for t in src.tables()] == [("a", "table"), ("v", "view")]
    with pytest.raises(sqlite3.OperationalError):
        src.query("INSERT INTO a VALUES (2, 'x')")
    prof = profile_table(src, "a")
    assert prof.rows == 1 and prof.freshness == to_epoch("2026-01-01 00:00:00")


def test_files_source_reads_csv_and_parquet(tmp_path):
    (tmp_path / "orders.csv").write_text("id,amount\n1,10\n2,20\n")
    duckdb.connect().execute(f"COPY (SELECT 1 AS k) TO '{tmp_path / 'keys.parquet'}' (FORMAT parquet)")
    (tmp_path / "notes.txt").write_text("ignored")
    src = FilesSource(str(tmp_path))
    assert sorted(t.name for t in src.tables()) == ["keys", "orders"]
    assert profile_table(src, "orders").columns["amount"].mean == 15


def test_open_source_rejects_unknown():
    with pytest.raises(ValueError):
        open_source("postgres://x")


# -- profile -----------------------------------------------------------------

def test_profile_numbers_match_sql():
    src = mk("""CREATE TABLE t AS SELECT i AS id, CASE WHEN i % 4 = 0 THEN NULL ELSE i * 1.5 END AS v,
                ['a','b','c'][i % 3 + 1] AS cat, TIMESTAMP '2026-01-01' + INTERVAL (i) HOUR AS updated_at
                FROM range(100) r(i)""")
    p = profile_table(src, "t")
    assert p.rows == 100 and p.freshness_col == "updated_at"
    v = p.columns["v"]
    assert v.nulls == 25 and v.min == 1.5 and v.max == pytest.approx(148.5)
    exp = src.query("SELECT avg(v), stddev_pop(v) FROM t")[0]
    assert v.mean == pytest.approx(exp[0]) and v.std == pytest.approx(exp[1], rel=1e-6)
    assert p.columns["cat"].top == pytest.approx({"a": 0.34, "b": 0.33, "c": 0.33})
    assert p.columns["id"].distinct == 100
    assert p.freshness == to_epoch(datetime(2026, 1, 5, 3))
    batch = profile_table(src, "t", where='"updated_at" > ?', params=[datetime(2026, 1, 5)])
    assert batch.rows == 3


def test_identifiers_are_quoted():
    src = mk('CREATE TABLE "weird ""name""" ("select" INTEGER, "a b" VARCHAR); '
             'INSERT INTO "weird ""name""" VALUES (1, \'x\')')
    p = profile_table(src, 'weird "name"')
    assert p.rows == 1 and set(p.columns) == {"select", "a b"}


# -- lineage -----------------------------------------------------------------

def test_lineage_from_sql_ast_ignores_ctes_and_finds_subqueries():
    sql = """CREATE VIEW v AS WITH recent AS (SELECT * FROM orders WHERE ts > now())
             SELECT r.*, c.name FROM recent r JOIN "customers" c USING (cid)
             WHERE r.id IN (SELECT order_id FROM main.refunds)"""
    assert tables_in_sql(sql) == {"orders", "customers", "refunds"}


def test_lineage_graph_and_dbt_manifest(tmp_path):
    g = Lineage.from_views({"stg": "SELECT * FROM raw", "fct": "SELECT * FROM stg JOIN dim USING (k)"},
                           known={"raw", "stg", "dim", "fct"})
    assert g.ancestors("fct") == {"stg", "raw", "dim"} and g.descendants("raw") == {"stg", "fct"}
    m = {"nodes": {"model.p.a": {"resource_type": "model", "name": "a", "depends_on": {"nodes": ["source.p.s.raw"]}},
                   "model.p.b": {"resource_type": "model", "name": "b", "depends_on": {"nodes": ["model.p.a"]}}},
         "sources": {"source.p.s.raw": {"name": "raw", "identifier": "raw_events"}}}
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(m))
    g2 = Lineage()
    g2.add_dbt_manifest(str(path))
    assert g2.edges() == [("a", "b", "dbt"), ("raw_events", "a", "dbt")]
    assert "flowchart LR" in g2.mermaid()


# -- statistics --------------------------------------------------------------

def test_stats_helpers():
    med, scale = robust([10, 10, 10, 10, 1000])  # one outlier barely moves the baseline
    assert med == 10 and scale < 5
    assert "cents" in units_hint(4800, 48)
    assert units_hint(50, 48) == ""
    assert psi({"a": .5, "b": .5}, {"a": .5, "b": .5}) == pytest.approx(0, abs=1e-9)
    assert psi({"a": .5, "b": .5}, {"a": .9, "b": .1}) > 0.25
    assert 25 < chi2_quantile(5) < 28  # true 99.99% quantile of chi2(5) is 25.7


# -- detection on controlled histories --------------------------------------

class Feed:
    """Append daily batches to one table and scan after each."""

    def __init__(self, per_day=100, contract=None):
        self.con = duckdb.connect()
        self.con.execute("SET TimeZone='UTC'")
        self.con.execute("CREATE TABLE ev (id BIGINT, amount DOUBLE, country VARCHAR, loaded_at TIMESTAMP)")
        self.con.execute("CREATE VIEW ev_daily AS SELECT country, sum(amount) s, max(loaded_at) loaded_at FROM ev GROUP BY 1")
        self.n, self.per_day = 0, per_day
        self.scanner = Scanner(DuckDBSource(con=self.con), History(), contract)

    def day(self, d, rows=None, amount=50.0, null_country=0.0, load=True, dup=False):
        if load:
            k = self.per_day + (d * 7 % 11) - 5 if rows is None else rows
            ts = T0 + timedelta(days=d) - timedelta(hours=4)
            vals = []
            for i in range(k):
                self.n += 1
                country = None if i < k * null_country else ["US", "CA", "MX"][i % 3]
                vals.append((self.n, amount + (i % 7), country, ts))
            cols = [r[0] for r in self.con.execute("DESCRIBE ev").fetchall()][:4]
            ins = f"INSERT INTO ev ({', '.join(cols)}) VALUES (?, ?, ?, ?)"
            for _ in range(2 if dup else 1):
                if vals:
                    self.con.executemany(ins, vals)
        return self.scanner.run(now=(T0 + timedelta(days=d)).timestamp())


def monitors(res):
    return {(f.table, f.monitor) for f in res.findings}


def test_quiet_while_learning_then_quiet_on_normal_days():
    f = Feed()
    first = f.day(0)
    assert "ev" in first.learning and not first.findings
    for d in range(1, 15):
        res = f.day(d)
    assert res.findings == [] and res.incidents == []


@pytest.mark.parametrize("kwargs,expect", [
    ({"rows": 0}, ("ev", "volume")),
    ({"rows": 400}, ("ev", "volume")),
    ({"amount": 5000.0}, ("ev", "distribution")),
    ({"null_country": 0.6}, ("ev", "nulls")),
    ({"load": False}, ("ev", "freshness")),
    ({"dup": True}, ("ev", "uniqueness")),
])
def test_each_monitor_fires(kwargs, expect):
    f = Feed()
    for d in range(10):
        f.day(d)
    res = f.day(10, **kwargs)
    if kwargs.get("load") is False:
        res = f.day(11, load=False)  # 2 days without a load
    assert expect in monitors(res), [x.message for x in res.findings]


def test_units_hint_on_cents_bug():
    f = Feed()
    for d in range(10):
        f.day(d)
    res = f.day(10, amount=5300.0)
    dist = [x for x in res.findings if x.monitor == "distribution" and x.table == "ev"][0]
    assert "cents" in dist.hint and "newest batch" in dist.message


def test_schema_changes_and_broken_view():
    f = Feed()
    for d in range(3):
        f.day(d)
    f.con.execute("ALTER TABLE ev RENAME COLUMN country TO region")
    f.con.execute("ALTER TABLE ev ADD COLUMN note VARCHAR")
    res = f.day(3)
    msgs = {(x.monitor, x.severity, x.table) for x in res.findings}
    assert ("schema", "high", "ev") in msgs and ("schema", "low", "ev") in msgs
    assert ("broken", "high", "ev_daily") in msgs
    inc = res.incidents[0]
    assert inc.root == "ev" and [s.table for s in inc.symptoms] == ["ev_daily"]
    assert inc.blast_radius == ["ev_daily"]


def test_table_disappearing():
    f = Feed()
    f.day(0)
    f.con.execute("DROP VIEW ev_daily")
    res = f.day(1)
    assert ("ev_daily", "schema") in monitors(res)


def test_incident_grouping_root_symptoms_and_notices():
    from vigil.detect import Finding
    g = Lineage()
    g.add("raw", "stg"); g.add("stg", "fct"); g.add("other", "fct2")
    fs = [Finding("stg", None, "freshness", "high", "stg stale"),
          Finding("raw", None, "freshness", "high", "raw stale", hint="load failed"),
          Finding("fct", "x", "nulls", "medium", "fct nulls"),
          Finding("other", "c", "schema", "low", "new column"),
          Finding("fct2", None, "volume", "medium", "fct2 low")]
    incs, notices = group(fs, g, {"raw": "data-team"})
    assert [i.root for i in incs] == ["raw", "fct2"]
    raw = incs[0]
    assert {s.table for s in raw.symptoms} == {"stg", "fct"} and raw.blast_radius == ["fct", "stg"]
    assert raw.owner == "data-team" and raw.likely_cause == "load failed"
    assert all(f.incident == raw.id for f in raw.causes + raw.symptoms)
    assert [n.message for n in notices] == ["new column"]


# -- contracts ---------------------------------------------------------------

def test_contract_rules_and_unknown_keys():
    src = mk("""CREATE TABLE o AS SELECT * FROM (VALUES (1, 'placed', 10.0, TIMESTAMP '2026-01-01'),
              (1, 'lost', -5.0, TIMESTAMP '2026-01-01'), (NULL, 'placed', 99999.0, TIMESTAMP '2026-01-01'))
              t(id, status, amount, updated_at)""")
    c = ct.Contract.parse({"tables": {
        "o": {"owner": "x", "freshness_hours": 1, "min_rows": 10, "columns": {
            "id": {"type": "BIGINT", "not_null": True, "unique": True},
            "status": {"accepted": ["placed", "shipped"]},
            "amount": {"min": 0, "max": 1000}, "missing": {"not_null": True}}},
        "nope": {}}})
    prof = {"o": profile_table(src, "o")}
    msgs = " | ".join(f.message for f in ct.check(src, c, prof, to_epoch(datetime(2026, 1, 2))))
    for needle in ("at least 10", "freshness SLA", "is INTEGER; contract says BIGINT", "1 nulls",
                   "duplicate", "'lost' ×1", "values < min 0", "values > max 1000",
                   "o.missing is in the contract", "nope does not exist"):
        assert needle in msgs, needle
    with pytest.raises(ValueError, match="unknown"):
        ct.Contract.parse({"tables": {"o": {"freshnes_hours": 1}}})
    with pytest.raises(ValueError, match="unknown"):
        ct.Contract.parse({"tables": {"o": {"columns": {"id": {"nullable": False}}}}})


def test_generated_contract_parses_and_passes_on_its_own_data():
    import tomllib
    src = mk("""CREATE TABLE orders AS SELECT i AS order_id, ['a','b'][i % 2 + 1] AS status,
                i * 2.0 AS amount FROM range(50) r(i)""")
    from vigil.profile import profile_all
    profs = profile_all(src)
    text = ct.generate(profs, owner="team")
    c = ct.Contract.parse(tomllib.loads(text))
    assert c.tables["orders"]["columns"]["order_id"]["unique"] is True
    assert c.tables["orders"]["columns"]["status"]["accepted"] == ["a", "b"]
    assert ct.check(src, c, profs, time.time()) == []
