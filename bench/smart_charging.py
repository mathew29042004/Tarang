"""Smart-charging drill: overload a transformer with chargers behind it and watch the loop close.

1. Injects TRANSFORMER_OVERLOAD (a heat wave plus every vehicle at a depot plugging in at once).
2. Follows that transformer minute by minute: loading, EV power, the cap Flink sends, the cap
   the chargers report back.
3. Reports how high the loading went, how fast the first cap arrived, and where the loading
   settled with the cap in force.

    python3 bench/smart_charging.py
"""
from __future__ import annotations

import json
import time

from tarang import ch, inject, results_path


def main() -> dict:
    t0 = int(time.time() * 1000)
    inject("TRANSFORMER_OVERLOAD")
    label = None
    for _ in range(30):
        rows = ch("""SELECT entity_id, note, toUnixTimestamp64Milli(start_time) AS s, toUnixTimestamp64Milli(end_time) AS e
                     FROM tarang.labels WHERE fault = 'TRANSFORMER_OVERLOAD'
                     AND start_time >= fromUnixTimestamp64Milli({t:Int64}) - INTERVAL 2 SECOND ORDER BY start_time LIMIT 1""", t=t0)
        if rows:
            label = rows[0]
            break
        time.sleep(2)
    if not label:
        raise SystemExit("no TRANSFORMER_OVERLOAD label appeared")
    dt = label["entity_id"]
    print(f"overload on {dt} ({label['note']}) for {(label['e'] - label['s']) / 60000:.0f} min")
    time.sleep(max(0, (label["e"] + 4 * 60_000 - time.time() * 1000) / 1000))

    minutes = ch("""
        SELECT toUnixTimestamp64Milli(t.window_start) AS ts,
               round(100 * (t.import_kw - t.export_kw + t.ev_kw) / (a.kva * 0.9), 1) AS loading_pct,
               round(t.ev_kw, 1) AS ev_kw, round(t.min_voltage_v, 1) AS min_v
        FROM tarang.transformer_1m AS t FINAL
        INNER JOIN (SELECT id, kva FROM tarang.assets FINAL WHERE entity_type = 'transformer') AS a ON a.id = t.transformer_id
        WHERE t.transformer_id = {dt:String} AND t.window_start >= fromUnixTimestamp64Milli({s:Int64}) - INTERVAL 2 MINUTE
          AND t.window_start < fromUnixTimestamp64Milli({e:Int64}) + INTERVAL 4 MINUTE
        ORDER BY ts""", dt=dt, s=label["s"], e=label["e"])
    controls = ch("""
        SELECT toUnixTimestamp64Milli(issued_at) AS issued_ms, toUnixTimestamp64Milli(kafka_time) AS kafka_ms,
               limit_kw, loading_pct, reason
        FROM tarang.charging_controls WHERE transformer_id = {dt:String}
          AND issued_at >= fromUnixTimestamp64Milli({s:Int64}) ORDER BY issued_at""", dt=dt, s=label["s"])
    alarm = ch("""SELECT toUnixTimestamp64Milli(min(kafka_time)) AS k FROM tarang.events FINAL
                  WHERE type = 'DT_OVERLOAD' AND entity_id = {dt:String} AND start_time >= fromUnixTimestamp64Milli({s:Int64}) - INTERVAL 1 MINUTE""",
               dt=dt, s=label["s"])
    for m in minutes:
        print(time.strftime("%H:%M", time.localtime(m["ts"] / 1000)), f"{m['loading_pct']:>6}%  EV {m['ev_kw']:>6} kW  min {m['min_v']} V")
    first_cap = next((c for c in controls if c["limit_kw"] > 0), None)
    release = next((c for c in controls if c["limit_kw"] == 0), None)
    during = [m for m in minutes if label["s"] <= m["ts"] < label["e"]]
    capped = [m for m in during if first_cap and m["ts"] >= first_cap["issued_ms"] + 60_000]
    res = {
        "transformer": dt, "note": label["note"], "overload_minutes": round((label["e"] - label["s"]) / 60000),
        "peak_loading_pct": max((m["loading_pct"] for m in during), default=None),
        "alarm_after_s": round((alarm[0]["k"] - label["s"]) / 1000, 1) if alarm and alarm[0]["k"] else None,
        "first_cap_after_s": round((first_cap["kafka_ms"] - label["s"]) / 1000, 1) if first_cap else None,
        "first_cap_kw": first_cap["limit_kw"] if first_cap else None,
        "loading_with_cap_pct": round(sum(m["loading_pct"] for m in capped) / len(capped), 1) if capped else None,
        "max_loading_with_cap_pct": max((m["loading_pct"] for m in capped), default=None),
        "released": bool(release), "commands": len(controls), "minutes": minutes,
    }
    return res


if __name__ == "__main__":
    r = main()
    print(json.dumps({k: v for k, v in r.items() if k != "minutes"}, indent=1))
    results_path().mkdir(parents=True, exist_ok=True)
    (results_path() / "smart_charging.json").write_text(json.dumps(r, indent=1))
