# Vigil design notes

## 1. Pipeline of one scan

```
open source (read-only) → profile every table (1 query each)
   → profile newest batch (rows newer than last scan's freshness)
   → monitors vs history  +  contract checks
   → lineage from view SQL / dbt / declared edges
   → group findings into incidents (root, symptoms, blast radius)
   → record profile + findings → report / CI exit code / Pulse / webhook
```

## 2. Profiling: one scan per table

Every column aggregate (count, non-null count, distinct, min, max, mean, mean of squares) goes into **one SELECT**, so a 30-column table is read once. The standard deviation comes from E[x²] − E[x]². Low-cardinality text columns (≤ 50 distinct values) also get their top-20 value shares. Identifiers are always quoted (`qi()`), so a table named `weird "name"` or a column named `select` works (tested). Values go in bound parameters.

## 3. History, long and narrow

`metrics(run_ts, table, column, metric, value)` instead of one column per metric. A new metric needs no migration, and every monitor reads history the same way. Schema snapshots and value distributions sit in their own tables. History lives in a separate DuckDB file: Vigil never writes to the database it watches.

## 4. Robust baselines

A mean and standard deviation over history get dragged by the very incidents you want to catch: one bad day widens the band and hides the next one. Vigil uses the **median** and **MAD × 1.4826** (≈ standard deviation for normal data, but one outlier barely moves it). Monitors stay silent ("learning") until 5 scans exist. Contracts cover day one.

## 5. Noise floors

A perfectly regular history has MAD = 0, so any wobble becomes an infinite z-score. Each monitor gets a floor matched to how its number is noisy by nature:

| Number | Floor on the scale | Reason |
|---|---|---|
| rows per load | √(median load) | counts behave roughly like Poisson: ~n ± √n |
| a batch mean | std / √(batch rows) | standard error of a mean |
| any value | 2 % of the median | rounding and tiny drifts |
| category mix (PSI) | χ²₍k−1₎ 99.99th percentile ÷ n (Wilson–Hilferty), min 0.25 | vs a large reference, PSI on n rows ≈ χ²(k−1)/n under pure noise |

On top of z ≥ 4 (medium) / 8 (high), there's a minimum practical change (volume ≥ 10 % or 3 rows, mean ≥ 10 %). Statistically odd but trivial changes don't page.

## 6. Batch-aware monitoring

Whole-table metrics dilute. The demo's country-null bug made 69 % of one day's 60 customers null, which moves a 1,500-row table's null rate by under 3 points. A whole-table check missed it in the first version. Vigil now finds the rows newer than the freshness value the last scan saw and profiles only them (`WHERE loaded_at > ?`). Null-rate, mean and category monitors prefer the batch's numbers whenever 5 batch histories exist. This is the core idea behind partition-level monitoring in commercial tools.

Other fixes found the same way (tests or the demo, then a regression test):
- A view that stops binding is reported once as **broken**, not also as "disappeared".
- When a scan is missed (or a view was broken for a day), the next row delta spans 2 intervals. It's divided back to one before comparison.
- Text columns whose values are all timestamps are skipped by the category monitor, since every load brings "new values".

## 7. Incidents and lineage

Lineage for views comes from `json_serialize_sql`. DuckDB's own parser turns the view's SELECT into a syntax tree, and every `BASE_TABLE` node is an upstream edge, minus CTE names. That handles joins, subqueries, quoting and schemas without a hand-written parser. dbt manifests and declared edges merge into the same graph.

Grouping: a table with findings and **no ancestor with findings** is a root. Every other table with findings attaches to its most-upstream root as a symptom. The blast radius is every descendant of the root, including tables that look fine *yet*. Low findings (a new column) never open incidents on their own.

## 8. Results

**Demo, seed 11 (default):** 5/5 injected breaks caught on the day, 5/5 roots right, 0 incidents on 15 clean days, 35 findings → 8 incidents.

**Robustness, seeds 1–20** (`vigil demo --seeds 20`, ~11 min): 100/100 caught on the day, 100/100 roots right, 4 incidents on 300 clean days (1.3 %), 700 findings → 168 incidents. These seeds use the same generator with different random draws, so this checks that the thresholds aren't fitted to one random sequence. It doesn't check other kinds of data.

**Real data, read-only:** 7 daily backups of a working SQLite app database (106 tables after excluding internal `_*` tables): 12 findings. 6 were real schema migrations, 5 traced to one event worth checking, and 1 was a freshness flag on an irregular table. The first pass, before the timestamp-text fix and `--exclude`, gave 21 findings, and the drop is from removing noise, not from hiding signal.

## 9. Trade-offs I'd revisit at scale

- **Full scans.** Fine to tens of millions of rows on DuckDB. Beyond that: sample, push batch filters to partitions, or read table statistics.
- **Seasonality.** No weekday model yet. A Monday dip on a B2B table will look like a volume drop until there's a seasonal baseline.
- **Thresholds are global.** Per-table sensitivity, and feedback ("this alert was noise"), would tune them over time.
- **Only views are parsed for lineage.** Query-log mining (what actually reads what) is how large platforms build it.

## 10. Preflight (shift-left)

**Why build twice instead of parsing the diff.** Working out from a SQL diff what breaks means re-implementing name resolution, `SELECT *` expansion, CTEs and type inference. Preflight sidesteps all of it. It creates every model as a view in dependency order, once for the base branch and once for the PR, on the same source tables. DuckDB's binder then reports exactly which views fail and with what error. Output schemas come from `information_schema`. It's exact for anything DuckDB can bind.

**Indirect impact** is the point. A model whose SQL is unchanged but which now fails to build, changes columns, or changes totals is reported as "caused upstream". That's the impact the PR author can't see in their own diff.

**Cascades.** If `a` breaks, `b` and `c` (built on it) are not each reported with a confusing binder error. They're reported as "fails because `a` breaks first".

**Data diff.** With a warehouse file (attached `READ_ONLY`), each surviving model's row count, numeric column totals (key-like columns such as `*_id` skipped, since summing ids means nothing) and null counts are compared at a 1 % threshold. It's an aggregate diff, not a row-by-row diff: it says *that* revenue moved −5.3 %, not *which* rows. A keyed row diff is the next step.

**Sources vs models.** Contract rules on source tables are left to `vigil scan`. Preflight judges only what the PR can change.

**One comment.** The PR comment carries an HTML marker. Each run finds and edits it instead of adding another.
