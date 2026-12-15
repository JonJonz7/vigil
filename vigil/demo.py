"""A synthetic online-store warehouse, 30 daily loads, five injected incidents.

Everything here is generated. Nothing comes from a real company.

    raw_customers ─┐
                   ├─▶ stg_orders ─▶ fct_daily_revenue
    raw_orders ────┤
                   └─▶ fct_payments ◀── raw_payments

Loads land at 02:00 and Vigil scans at 06:00 each day. On five days
something breaks the way it breaks in real pipelines:

| day | what breaks                                         | should be caught by        |
|-----|-----------------------------------------------------|----------------------------|
| 18  | payments load fails (no rows arrive)                 | freshness + volume         |
| 21  | orders.amount arrives in cents instead of dollars    | distribution (×100 hint)   |
| 24  | customers.country stops being populated              | nulls                      |
| 26  | orders.status renamed to order_status upstream       | schema + broken view       |
| 28  | the orders batch is loaded twice                     | uniqueness + volume        |

Each break is repaired the next day (backfill or fix), like a real team
would. The demo then scores itself: was each incident caught on the day
it happened, was the *root* table named as the cause, and how many alerts
fired on the clean days.
"""
from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

import duckdb

from .contracts import Contract
from .history import History
from .scan import Scanner
from .sources import DuckDBSource

START = datetime(2026, 11, 1, tzinfo=timezone.utc)
COUNTRIES = ["US", "CA", "GB", "DE", "FR", "MX"]
STATUSES = ["placed", "shipped", "delivered", "cancelled"]
METHODS = ["card", "paypal", "gift_card"]

INCIDENTS = {
    18: ("raw_payments", "payments load failed: no new rows"),
    21: ("raw_orders", "amount loaded in cents instead of dollars"),
    24: ("raw_customers", "country stopped being populated"),
    26: ("raw_orders", "status column renamed upstream"),
    28: ("raw_orders", "orders batch loaded twice"),
}

CONTRACT = {
    "tables": {
        "raw_orders": {
            "owner": "orders-team", "freshness_hours": 30,
            "columns": {"order_id": {"type": "BIGINT", "not_null": True, "unique": True},
                        "amount": {"min": 0, "max": 5000}},
        },
        "raw_payments": {"owner": "payments-team", "freshness_hours": 30},
        "raw_customers": {"owner": "crm-team"},
    }
}

VIEWS = [
    """CREATE OR REPLACE VIEW stg_orders AS
       SELECT o.*, c.country FROM raw_orders o LEFT JOIN raw_customers c USING (customer_id)""",
    """CREATE OR REPLACE VIEW fct_daily_revenue AS
       SELECT date_trunc('day', created_at) AS day, country, sum(amount) AS revenue,
              count(*) AS orders, max(loaded_at) AS loaded_at
       FROM stg_orders GROUP BY ALL""",
    """CREATE OR REPLACE VIEW fct_payments AS
       SELECT p.*, o.status AS order_status FROM raw_payments p JOIN raw_orders o USING (order_id)""",
]


class Warehouse:
    def __init__(self, seed: int = 11, orders_per_day: int = 400):
        self.rng = random.Random(seed)
        self.per_day = orders_per_day
        self.con = duckdb.connect()
        self.con.execute("SET TimeZone='UTC'")
        self.con.execute("SET enable_progress_bar = false")
        self.con.execute("""
            CREATE TABLE raw_customers (customer_id BIGINT, email VARCHAR, country VARCHAR,
                                        created_at TIMESTAMP, loaded_at TIMESTAMP);
            CREATE TABLE raw_orders (order_id BIGINT, customer_id BIGINT, status VARCHAR,
                                     amount DOUBLE, created_at TIMESTAMP, loaded_at TIMESTAMP);
            CREATE TABLE raw_payments (payment_id BIGINT, order_id BIGINT, method VARCHAR,
                                       amount DOUBLE, paid_at TIMESTAMP, loaded_at TIMESTAMP);""")
        for v in VIEWS:
            self.con.execute(v)
        self.next_customer = self.next_order = self.next_payment = 1
        self.last_orders: list[tuple] = []
        self.pending_payments: list[tuple] = []

    def _ts(self, day: int, hour: float) -> datetime:
        return (START + timedelta(days=day, hours=hour)).replace(tzinfo=None)

    def load(self, day: int) -> None:
        r, c = self.rng, self.con
        loaded = self._ts(day, 2)
        cust = []
        for _ in range(max(10, int(r.gauss(60, 6)))):
            country = None if day == 24 and r.random() < 0.7 else r.choice(COUNTRIES)
            cust.append((self.next_customer, f"user{self.next_customer}@example.test", country,
                         self._ts(day - 1, r.uniform(0, 24)), loaded))
            self.next_customer += 1
        c.executemany("INSERT INTO raw_customers VALUES (?, ?, ?, ?, ?)", cust)

        orders, pays = [], []
        for _ in range(max(50, int(r.gauss(self.per_day, self.per_day * 0.08)))):
            amount = round(r.lognormvariate(3.7, 0.6), 2)
            if day == 21:
                amount = round(amount * 100, 2)  # the cents bug
            created = self._ts(day - 1, r.uniform(0, 24))
            orders.append((self.next_order, r.randrange(1, self.next_customer),
                           r.choices(STATUSES, [5, 3, 10, 1])[0], amount, created, loaded))
            if r.random() < 0.95:
                pays.append((self.next_payment, self.next_order, r.choice(METHODS), amount,
                             created + timedelta(minutes=r.uniform(1, 30)), loaded))
                self.next_payment += 1
            self.next_order += 1
        status_col = "order_status" if day >= 26 else "status"
        c.executemany(f"INSERT INTO raw_orders (order_id, customer_id, {status_col}, amount, "
                      "created_at, loaded_at) VALUES (?, ?, ?, ?, ?, ?)", orders)
        if day == 28:  # the batch loads twice
            c.executemany(f"INSERT INTO raw_orders (order_id, customer_id, {status_col}, amount, "
                          "created_at, loaded_at) VALUES (?, ?, ?, ?, ?, ?)", orders)
        if day == 18:
            self.pending_payments = pays  # the payments job dies; rows never land
        else:
            rows = self.pending_payments + pays
            self.pending_payments = []
            c.executemany("INSERT INTO raw_payments VALUES (?, ?, ?, ?, ?, ?)",
                          [p[:5] + (loaded,) for p in rows])

    def repair(self, day: int) -> None:
        """The morning after: the team fixes what broke yesterday."""
        c = self.con
        if day == 22:
            for t in ("raw_orders", "raw_payments"):
                c.execute(f"UPDATE {t} SET amount = round(amount / 100, 2) "
                          "WHERE loaded_at = ?", [self._ts(21, 2)])
        if day == 25:
            c.execute("UPDATE raw_customers SET country = 'US' WHERE country IS NULL")
        if day == 27:  # rename lands in the warehouse for real: the view is updated
            c.execute(VIEWS[2].replace("o.status", "o.order_status"))
        if day == 29:
            c.execute("CREATE OR REPLACE TABLE raw_orders AS SELECT DISTINCT * FROM raw_orders")

    def apply_schema_change(self, day: int) -> None:
        if day == 26:
            self.con.execute("ALTER TABLE raw_orders RENAME COLUMN status TO order_status")


def run(days: int = 30, seed: int = 11, orders_per_day: int = 400, verbose: bool = True) -> dict:
    wh = Warehouse(seed, orders_per_day)
    hist = History()
    scanner = Scanner(DuckDBSource(con=wh.con), hist, Contract.parse(CONTRACT), source_name="demo")
    log = []
    for day in range(1, days + 1):
        wh.repair(day)
        wh.apply_schema_change(day)
        wh.load(day)
        now = (START + timedelta(days=day, hours=6)).timestamp()
        res = scanner.run(now=now)
        log.append((day, res))
        if verbose and (res.incidents or day in INCIDENTS):
            tag = f"  <- injected: {INCIDENTS[day][1]}" if day in INCIDENTS else ""
            print(f"day {day:2d}: {len(res.findings)} findings -> {len(res.incidents)} incident(s){tag}")
            for i in res.incidents:
                print(f"        [{i.severity}] {i.title}")
    return score(log)


def score(log) -> dict:
    caught, root_ok, clean_alerts, findings, incidents = [], [], [], 0, 0
    after = {d + 1 for d in INCIDENTS}  # repair / catch-up days
    for day, res in log:
        findings += len(res.findings)
        incidents += len(res.incidents)
        if day in INCIDENTS:
            root, _ = INCIDENTS[day]
            caught.append(bool(res.incidents))
            root_ok.append(any(i.root == root for i in res.incidents))
        elif day > 5 and day not in after:
            clean_alerts.append(len(res.incidents))
    last = log[-1][1]
    return {"days": len(log), "injected": sum(1 for d in INCIDENTS if d <= len(log)), "caught_same_day": sum(caught),
            "root_named_correctly": sum(root_ok),
            "clean_days": len(clean_alerts), "incidents_on_clean_days": sum(clean_alerts),
            "total_findings": findings, "total_incidents": incidents,
            "last_scan_seconds": round(last.seconds, 3), "last_scan_rows": last.stats["rows"]}
