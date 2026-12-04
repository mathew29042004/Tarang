"""Small stdlib-only helpers shared by the bench scripts (no pip install needed).

ClickHouse over HTTP, the Flink REST API, the simulator's control port and docker compose.
"""
from __future__ import annotations

import json
import os
import subprocess
import time
import urllib.parse
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CH = os.environ.get("TARANG_CLICKHOUSE", "http://localhost:8123")
CH_AUTH = ("tarang", "tarang")
FLINK = os.environ.get("TARANG_FLINK", "http://localhost:8081")
SIM = os.environ.get("TARANG_SIM", "http://localhost:9101")


def _req(url: str, data: bytes | None = None, method: str | None = None, auth=None, timeout=30):
    req = urllib.request.Request(url, data=data, method=method)
    if auth:
        import base64
        req.add_header("Authorization", "Basic " + base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode())
    if data is not None and method != "GET":
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"{e.code} from {url.split('?')[0]}: {e.read().decode(errors='replace')[:500]}") from None


def ch(sql: str, **params) -> list[dict]:
    """Run a query; {name:Type} placeholders are filled from params."""
    q = {"default_format": "JSON", "output_format_json_quote_64bit_integers": "0"}
    q.update({f"param_{k}": str(v) for k, v in params.items()})
    body = _req(CH + "/?" + urllib.parse.urlencode(q), sql.encode(), "POST", CH_AUTH)
    return json.loads(body)["data"] if body.strip() else []


def ch_exec(sql: str) -> None:
    _req(CH + "/", sql.encode(), "POST", CH_AUTH)


def ch_one(sql: str, **params):
    rows = ch(sql, **params)
    return next(iter(rows[0].values())) if rows else None


def flink(path: str, body: dict | None = None, method: str | None = None):
    data = json.dumps(body).encode() if body is not None else None
    raw = _req(FLINK + path, data, method or ("POST" if data else "GET"))
    return json.loads(raw) if raw else {}


def job_id() -> str | None:
    try:
        jobs = flink("/jobs/overview")["jobs"]
    except Exception:
        return None
    running = [j for j in jobs if j["state"] == "RUNNING"]
    return running[0]["jid"] if running else None


def wait_for_job(timeout=240) -> str:
    t0 = time.time()
    while time.time() - t0 < timeout:
        jid = job_id()
        if jid:
            v = flink(f"/jobs/{jid}")
            if all(x["status"] == "RUNNING" for x in v["vertices"]):
                return jid
        time.sleep(3)
    raise TimeoutError("Flink job did not reach RUNNING")


def inject(fault: str, attempts: int = 30) -> None:
    """Ask the simulator to inject a fault; retries while it is (re)starting."""
    for i in range(attempts):
        try:
            _req(f"{SIM}/inject?fault={fault}", b"", "POST")
            return
        except (urllib.error.URLError, ConnectionError, RuntimeError):
            if i == attempts - 1:
                raise
            time.sleep(2)


def compose(*args: str, env: dict | None = None, check=True) -> str:
    e = dict(os.environ)
    e.update(env or {})
    r = subprocess.run(["docker", "compose", *args], cwd=ROOT, env=e, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(r.stderr)
    return r.stdout


def results_path() -> Path:
    return ROOT / "docs" / "results"
