"""Six pull requests against the synthetic store warehouse, scored.

The warehouse is the same generated data as ``vigil demo`` (10 days of
loads). Models are dbt-style SQL files. Each PR is one realistic edit;
the expected verdict is what a careful reviewer would want.

| PR | change                                              | expected |
|----|-----------------------------------------------------|----------|
| 1  | rename stg_orders.amount → order_amount             | block: fct_daily_revenue no longer builds |
| 2  | cast customer_id to VARCHAR in stg_orders           | block: breaks the stg_orders contract     |
| 3  | exclude cancelled orders in stg_orders              | warn: revenue downstream drops            |
| 4  | refactor fct_daily_revenue into a CTE, same output  | pass                                      |
| 5  | add a channel column to stg_orders                  | pass (FYI: new column)                    |
| 6  | inner-join payments into stg_orders                 | warn: unpaid orders silently disappear    |
"""
from __future__ import annotations

import tempfile
from datetime import timedelta
from pathlib import Path

from . import contracts as ct
from . import demo
from . import preflight as pf

BASE = {
    "stg_orders": """{{ config(materialized='view') }}
select o.order_id, o.customer_id, o.status, o.amount, o.created_at, c.country
from {{ source('shop', 'raw_orders') }} o
left join {{ source('shop', 'raw_customers') }} c using (customer_id)""",
    "fct_daily_revenue": """select date_trunc('day', created_at) as day, country,
       sum(amount) as revenue, count(*) as orders
from {{ ref('stg_orders') }}
group by all""",
    "fct_payments": """select p.payment_id, p.order_id, p.method, p.amount, o.status
from {{ source('shop', 'raw_payments') }} p
join {{ ref('stg_orders') }} o using (order_id)""",
}

CONTRACT = {"tables": {"stg_orders": {"owner": "analytics", "columns": {
    "order_id": {"type": "BIGINT", "not_null": True, "unique": True},
    "customer_id": {"type": "BIGINT"}, "amount": {"min": 0}}}}}


def _edit(model: str, old: str, new: str) -> dict[str, str]:
    m = dict(BASE)
    assert old in m[model], (model, old)
    m[model] = m[model].replace(old, new)
    return m


PRS = [
    ("rename amount to order_amount in stg_orders", "block",
     _edit("stg_orders", "o.amount,", "o.amount as order_amount,")),
    ("cast customer_id to VARCHAR in stg_orders", "block",
     _edit("stg_orders", "o.customer_id,", "cast(o.customer_id as varchar) as customer_id,")),
    ("exclude cancelled orders in stg_orders", "warn",
     _edit("stg_orders", "using (customer_id)", "using (customer_id)\nwhere o.status <> 'cancelled'")),
    ("refactor fct_daily_revenue into a CTE", "pass",
     {**BASE, "fct_daily_revenue": """with orders as (select * from {{ ref('stg_orders') }})
select date_trunc('day', created_at) as day, country, sum(amount) as revenue, count(*) as orders
from orders group by all"""}),
    ("add channel column to stg_orders", "pass",
     _edit("stg_orders", "c.country\n", "c.country, 'web' as channel\n")),
    ("inner-join payments into stg_orders (drops unpaid orders)", "warn",
     _edit("stg_orders", "using (customer_id)",
           "using (customer_id)\njoin {{ source('shop', 'raw_payments') }} p using (order_id)")),
]


def make_warehouse(path: str, days: int = 10) -> None:
    wh = demo.Warehouse(seed=3, orders_per_day=300)
    for d in range(1, days + 1):
        wh.load(d)
    wh.con.execute(f"ATTACH '{path}' AS out")
    for t in ("raw_orders", "raw_customers", "raw_payments"):
        wh.con.execute(f"CREATE TABLE out.{t} AS SELECT * FROM {t}")
    wh.con.execute("DETACH out")


def run(verbose: bool = True) -> dict:
    with tempfile.TemporaryDirectory() as tmp:
        wh = str(Path(tmp) / "warehouse.duckdb")
        make_warehouse(wh)
        contract = ct.Contract.parse(CONTRACT)
        results = []
        for title, expected, head in PRS:
            rep = pf.compare(BASE, head, warehouse=wh, contract=contract)
            ok = rep.verdict == expected
            results.append((title, expected, rep.verdict, ok, rep))
            if verbose:
                print(f"{'ok ' if ok else 'MISS'} [{rep.verdict:<5}] {title}")
                for f in rep.findings:
                    print(f"        {f.level:<5} {f.message}")
    return {"prs": len(results), "correct": sum(r[3] for r in results),
            "verdicts": {r[0]: {"expected": r[1], "got": r[2]} for r in results}}
