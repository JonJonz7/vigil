"""Send scan results onward: metrics to Pulse, incidents to a webhook.

Pulse integration means data health sits next to app health: one
dashboard shows "checkout p95 is up" *and* "orders table is stale", and
Pulse's alert engine can page on either. Metrics sent (service "vigil"):

    vigil.table.rows{table}            row count
    vigil.table.freshness_lag_s{table} seconds since the newest row
    vigil.incidents{severity}          open incidents this scan
    vigil.scan.seconds                 how long the scan took
"""
from __future__ import annotations

import gzip
import json
import urllib.error
import urllib.request

from .scan import ScanResult


def pulse_metrics(r: ScanResult) -> list[dict]:
    m = []
    for t, p in r.profiles.items():
        m.append({"name": "vigil.table.rows", "kind": "gauge", "value": p.rows, "ts": r.now,
                  "tags": {"table": t}})
        if p.freshness is not None:
            m.append({"name": "vigil.table.freshness_lag_s", "kind": "gauge",
                      "value": max(0.0, r.now - p.freshness), "ts": r.now, "tags": {"table": t}})
    for sev in ("high", "medium"):
        m.append({"name": "vigil.incidents", "kind": "gauge", "ts": r.now, "tags": {"severity": sev},
                  "value": sum(1 for i in r.incidents if i.severity == sev)})
    m.append({"name": "vigil.scan.seconds", "kind": "gauge", "value": r.seconds, "ts": r.now})
    return m


def _post(url: str, body: dict, headers: dict, timeout: float = 10) -> int:
    data = gzip.compress(json.dumps(body, default=str).encode())
    req = urllib.request.Request(url, data=data, method="POST",
                                 headers={"Content-Type": "application/json",
                                          "Content-Encoding": "gzip", **headers})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code
    except OSError:
        return 0


def to_pulse(r: ScanResult, endpoint: str, api_key: str) -> int:
    return _post(f"{endpoint.rstrip('/')}/v1/metrics",
                 {"resource": {"service": "vigil"}, "metrics": pulse_metrics(r)},
                 {"X-Pulse-Key": api_key.strip()})


def to_webhook(r: ScanResult, url: str) -> int | None:
    if not url.startswith(("https://", "http://127.0.0.1", "http://localhost")):
        raise ValueError("webhook must be https (or localhost for testing)")
    if not r.incidents:
        return None
    text = "\n".join(f"[{i.severity}] {i.title}" for i in r.incidents)
    body = {"text": f"Vigil: {len(r.incidents)} data incident(s)\n{text}",
            "incidents": [{"id": i.id, "root": i.root, "severity": i.severity, "title": i.title,
                           "blast_radius": i.blast_radius} for i in r.incidents]}
    data = json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method="POST",
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code
    except OSError:
        return 0
