# Vigil: data observability that works on the first run

Point Vigil at a database and it **profiles every table, learns what normal
looks like, and tells you when data breaks**. It also uses lineage to work out
**which upstream table caused it** and **what downstream is affected**. You
don't need any YAML to start. It's one `pip install`, read-only, with no server
and no account.

```bash
pip install -e .                     # Python 3.11+, one dependency (duckdb)
vigil scan duckdb:warehouse.duckdb   # or sqlite:app.db, or files:exports/
```

```
[HIGH] incident baa4fb2a  raw_orders: raw_orders.amount average is 4,978.31 in the newest batch; normally ~48.29; 3 downstream tables affected
       owner: orders-team
       likely cause: ratio ≈ ×100: dollars→cents? Looks like a units change upstream.
       cause    distribution raw_orders.amount average is 4,978.31 in the newest batch; normally ~48.29
       cause    contract     raw_orders.amount has 144 values > max 5000
       symptom  distribution fct_payments.amount average is 4,907.40 in the newest batch; normally ~48.28
       symptom  distribution stg_orders.amount average is 4,978.31 in the newest batch; normally ~48.29
       symptom  distribution fct_daily_revenue.revenue average is 295,379.67 in the newest batch; normally ~3,331.74
       blast radius: fct_daily_revenue, fct_payments, stg_orders
```
(Real output from day 21 of `vigil demo`. A learned monitor and a contract both
caught the cents bug, and three downstream symptoms fold into one incident.)

It's a self-directed project, and the demo warehouse is synthetic. It is
inspired by commercial data-observability tools (Monte Carlo, Bigeye,
Anomalo), contract and test frameworks (Great Expectations, Soda, dbt tests)
and lineage tools (OpenLineage, DataHub). Vigil is meant to show the core ideas
working end to end, small enough to read.

## Why this exists

Pipelines rarely fail loudly. They fail *quietly*: a load that brings 0 rows, a
field that stops being populated, a price arriving in cents, a renamed column
that breaks one view three hops away. The dashboard still renders, and the
numbers are just wrong. Tests catch what you thought to write a test for.
Observability catches the rest.

## What it does

| Capability | How | Why it matters |
|---|---|---|
| **Zero-config monitors** | 7 monitors (freshness, volume, schema, nulls, distribution, uniqueness, categories) learn baselines from scan history with robust statistics (median/MAD) | Useful on day 5 without anyone writing a rule |
| **Batch-aware** | Column monitors profile **only the rows that arrived since the last scan** | 70% nulls in today's load is a crisis; in a 1,500-row table it's a 3-point blip that whole-table checks miss |
| **Noise-aware thresholds** | Counts floor at √n, means at the standard error, PSI at a χ² quantile for the batch size | Small tables and small batches don't page on random wobble |
| **Root-cause incidents** | Lineage from **DuckDB's own SQL parser** (views), dbt `manifest.json`, or declared edges. Downstream findings are grouped under the upstream root | One broken load = one incident with a blast radius, not ten alerts |
| **Data contracts** | TOML: types, not-null, unique, accepted values, ranges, row minimums, freshness SLA, owner. `vigil contract init` drafts one from today's data | Encodes what people *know*. Works from the first scan |
| **CI gate** | `--fail-on high` exit code, Markdown written to `$GITHUB_STEP_SUMMARY` | Bad data blocks a merge the way a failing test does |
| **Plain hints** | Ratio checks (×100 → "dollars→cents?"), "load ran but brought nothing", "join fanned out" | Tells the on-call person where to look first |
| **Pulse integration** | `--pulse URL` sends row counts, freshness lag and incident counts to [Pulse](https://github.com/JonJonz7/pulse) | Data health on the same dashboard and alerting as app health |
| **Read-only, local** | DuckDB `read_only=True`, SQLite `mode=ro`. History lives in its own file | Safe to point at production. Data never leaves the machine |

Sources: `duckdb:<file>`, `sqlite:<file>`, `files:<folder>` (CSV, Parquet, JSON).

## Measured results

**The synthetic warehouse demo** (`vigil demo`): 30 daily loads into a 6-table
store warehouse (3 raw tables, 3 views), with 5 injected breaks, each repaired
the next day.

| Day | Injected break | Vigil's incident (root table named) |
|---|---|---|
| 18 | payments load fails | `raw_payments` got 0 new rows; usually ~393 |
| 21 | amounts arrive in cents | `raw_orders.amount` ~4,978 vs ~48, hint "dollars→cents?" (also `raw_payments`, which copies the amount) |
| 24 | country stops being populated | `raw_customers.country` 69% null in the newest batch, normally 0% |
| 26 | `status` renamed upstream | column `raw_orders.status` removed, `fct_payments` broken, 3 tables downstream |
| 28 | batch loaded twice | `raw_orders` got 778 new rows vs ~402, plus `order_id` no longer unique |

Seed 11 (the default) catches **5/5 on the day**, names the right **root 5/5**,
raises **0 incidents on 15 clean days**, and groups 35 findings into 8
incidents. The 20-seed robustness run is in [docs/DESIGN.md](docs/DESIGN.md#8-results).
Thresholds were tuned while building the demo, which is why it's rerun across
seeds it never saw.

**Real data, read-only**: replaying 7 daily backups of a working SQLite
application database (106 tables, ~129k rows, about 6 s per scan on a 2017
laptop) produced 12 findings. 6 were schema changes that matched real
migrations, 5 pointed to one real-looking event (a column going from 54% to
99% null while ids shifted), and 1 was a freshness flag on an
irregularly-updated table. The database isn't included. It's personal data.

## Quick start

```bash
uv venv --python 3.12 .venv && uv pip install -e '.[dev]'
.venv/bin/python -m pytest -q                 # 27 tests
.venv/bin/python -m vigil demo                # the scorecard above

vigil contract init duckdb:wh.duckdb --owner data-team > vigil.contract.toml   # then edit
vigil scan duckdb:wh.duckdb --exclude '_*' --format html -o vigil-report.html
vigil lineage duckdb:wh.duckdb                # Mermaid graph
vigil scan duckdb:wh.duckdb --dbt-manifest target/manifest.json --fail-on high
```

In CI ([examples/github-action.yml](examples/github-action.yml)), cache
`.vigil.duckdb` between runs so baselines persist.

## Design notes

[docs/DESIGN.md](docs/DESIGN.md) covers why robust statistics, why
batch-level profiling, how the noise floors are derived, how incidents choose a
root, and what each choice costs.

## Limits

- Batch detection needs a timestamp column that moves forward on each load (`loaded_at`, `updated_at`, …). Tables without one fall back to whole-table profiles.
- No seasonality model yet (weekday/weekend). A weekly-cadence table needs several weeks of history.
- Only *view* lineage is automatic. Tables built by external jobs need dbt or declared edges.
- Profiles do full scans. Fine to tens of millions of rows on DuckDB. Bigger tables need sampling or partition pushdown.
- Postgres/Snowflake/BigQuery connectors aren't included yet (the `Source` interface is 5 methods).

MIT license.
