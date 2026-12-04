"""Detection precision and recall against the simulator's ground-truth labels.

Every injected fault is a label (fault, entity, start, end). A label counts as
detected if an event of the matching type, on the same entity (any substation
for grid-wide frequency faults), starts inside the label's window plus a grace
period. Events that match no label are false positives. Grid-wide frequency
excursions raise one event per substation by design; they are counted per
incident, not per substation.

    python3 bench/accuracy.py --minutes 120
"""
from __future__ import annotations

import argparse
import json
import statistics
import time

from tarang import ch, results_path

EXPECT = {
    "UNDER_FREQUENCY": "UNDER_FREQUENCY",
    "OVER_FREQUENCY": "OVER_FREQUENCY",
    "VOLTAGE_SAG": "VOLTAGE_SAG",
    "SUBSTATION_OUTAGE": "SUBSTATION_OUTAGE",
    "TAMPER_COVER": "TAMPER_COVER",
    "TAMPER_REVERSE_FLOW": "TAMPER_REVERSE_FLOW",
    "TAMPER_BYPASS": "SUSPECTED_BYPASS",
    "CHARGER_FAULT": "CHARGER_FAULT",
    "CHARGER_STUCK": "CHARGER_STUCK",
    "HANDSHAKE_FAILURES": "HANDSHAKE_FAILURES",
    "TRANSFORMER_OVERLOAD": "DT_OVERLOAD",
    "TAP_FAULT": "DT_OVERVOLTAGE",
    "INVERTER_DEGRADED": "INVERTER_UNDERPERFORMING",
}
# Consequences of a fault that are correct to report too (an overloaded transformer's
# customers do see low voltage). They are neither credited nor counted as false positives.
SECONDARY = {"TRANSFORMER_OVERLOAD": {"DT_UNDERVOLTAGE"}}
# Events that physics can produce without an injected fault (a depot charging its fleet at the
# evening peak really overloads a transformer). Unlabelled ones are checked against the data.
PHYSICAL = {"DT_OVERLOAD", "DT_UNDERVOLTAGE", "DT_OVERVOLTAGE", "DT_REVERSE_POWER"}
MINUTE_BASED = PHYSICAL | {"SUSPECTED_BYPASS", "INVERTER_UNDERPERFORMING"}
# Pipeline faults (late uploads, duplicates) are not supposed to raise events;
# they are checked by completeness.py and late_data.py instead.
PIPELINE_FAULTS = {"BACKHAUL_LOSS", "DUPLICATE_BATCH"}
GRACE_MS = {"TAMPER_BYPASS": 3 * 3 * 60_000, "INVERTER_DEGRADED": 3 * 3 * 60_000, "TRANSFORMER_OVERLOAD": 3 * 60_000,
            "TAP_FAULT": 4 * 60_000}  # bypass needs two full 3-min windows after warm-up
DEFAULT_GRACE_MS = 30_000


def confirmed_by_data(d: dict) -> bool:
    """An unlabelled transformer event is real if the minute it started in shows the condition."""
    rows = ch("""
        SELECT 100 * (t.import_kw - t.export_kw + t.ev_kw) / (a.kva * 0.9) AS loading,
               t.low_voltage / greatest(1, t.meter_readings) AS low, t.high_voltage / greatest(1, t.meter_readings) AS high
        FROM tarang.transformer_1m AS t FINAL
        INNER JOIN (SELECT id, kva FROM tarang.assets FINAL WHERE entity_type = 'transformer') AS a ON a.id = t.transformer_id
        WHERE t.transformer_id = {dt:String} AND t.window_start = toStartOfMinute(fromUnixTimestamp64Milli({s:Int64}))""",
              dt=d["entity_id"], s=d["s"])
    if not rows:
        return False
    r = rows[0]
    return {"DT_OVERLOAD": r["loading"] > 100, "DT_REVERSE_POWER": r["loading"] < -20,
            "DT_UNDERVOLTAGE": r["low"] >= 0.5, "DT_OVERVOLTAGE": r["high"] >= 0.5}[d["type"]]


def main(minutes: int, settle_min: int) -> dict:
    now = int(time.time() * 1000)
    lo, hi = now - minutes * 60_000, now - settle_min * 60_000
    labels = ch("""
        SELECT label_id, fault, entity_type, entity_id, toUnixTimestamp64Milli(start_time) AS s, toUnixTimestamp64Milli(end_time) AS e
        FROM tarang.labels FINAL
        WHERE start_time >= fromUnixTimestamp64Milli({lo:Int64}) AND start_time <= fromUnixTimestamp64Milli({hi:Int64})""", lo=lo, hi=hi)
    events = ch("""
        SELECT event_id, type, entity_type, entity_id, toUnixTimestamp64Milli(start_time) AS s,
               toUnixTimestamp64Milli(trigger_time) AS t, toUnixTimestamp64Milli(kafka_time) AS k
        FROM tarang.events FINAL
        WHERE start_time >= fromUnixTimestamp64Milli({lo:Int64}) AND start_time <= fromUnixTimestamp64Milli({hi:Int64})""", lo=lo, hi=hi)

    # Collapse grid-wide frequency events into incidents (same type, within 30 s).
    incidents, rest = [], []
    for e in sorted(events, key=lambda x: x["s"]):
        if e["type"] in ("UNDER_FREQUENCY", "OVER_FREQUENCY"):
            if incidents and incidents[-1]["type"] == e["type"] and e["s"] - incidents[-1]["s"] < 30_000:
                incidents[-1]["substations"] += 1
                incidents[-1]["k"] = min(incidents[-1]["k"], e["k"])
                continue
            incidents.append({**e, "entity_id": "GRID", "substations": 1})
        else:
            rest.append(e)
    detections = incidents + rest

    per_type: dict[str, dict] = {}
    used = set()
    for l in labels:
        if l["fault"] in PIPELINE_FAULTS:
            continue
        want = EXPECT.get(l["fault"])
        grace = GRACE_MS.get(l["fault"], DEFAULT_GRACE_MS)
        st = per_type.setdefault(l["fault"], {"labels": 0, "detected": 0, "delays_ms": []})
        st["labels"] += 1
        match = None
        for i, d in enumerate(detections):
            if i in used or d["type"] != want:
                continue
            if l["entity_id"] != "GRID" and d["entity_id"] != l["entity_id"]:
                continue
            # Minute-window detections start at the top of their minute, up to 60 s before the
            # fault itself; sample-based ones start within a few seconds of it.
            early = 61_000 if d["type"] in MINUTE_BASED else 5_000
            if l["s"] - early <= d["s"] <= l["e"] + grace:
                match = i
                break
        if match is not None:
            used.add(match)
            st["detected"] += 1
            st["delays_ms"].append(detections[match]["k"] - l["s"])

    # Secondary consequences of labelled faults.
    for l in labels:
        for t in SECONDARY.get(l["fault"], ()):
            for i, d in enumerate(detections):
                if i not in used and d["type"] == t and d["entity_id"] == l["entity_id"] \
                        and l["s"] - 61_000 <= d["s"] <= l["e"] + GRACE_MS.get(l["fault"], DEFAULT_GRACE_MS):
                    used.add(i)

    false_pos: dict[str, int] = {}
    confirmed_natural: dict[str, int] = {}
    for i, d in enumerate(detections):
        if i in used:
            continue
        if d["type"] in PHYSICAL and confirmed_by_data(d):
            confirmed_natural[d["type"]] = confirmed_natural.get(d["type"], 0) + 1
            continue
        false_pos[d["type"]] = false_pos.get(d["type"], 0) + 1

    out = {"window_minutes": minutes, "labels": sum(v["labels"] for v in per_type.values()),
           "detected": sum(v["detected"] for v in per_type.values()),
           "detections": len(detections), "false_positives": sum(false_pos.values()),
           "false_positives_by_type": false_pos, "unlabelled_but_confirmed_by_data": confirmed_natural,
           "by_fault": {}}
    for k, v in sorted(per_type.items()):
        d = v["delays_ms"]
        out["by_fault"][k] = {"labels": v["labels"], "detected": v["detected"],
                              "recall": round(v["detected"] / v["labels"], 3) if v["labels"] else None,
                              "median_time_to_detect_s": round(statistics.median(d) / 1000, 2) if d else None}
    out["recall"] = round(out["detected"] / out["labels"], 3) if out["labels"] else None
    tp = out["detected"]
    out["precision"] = round(tp / (tp + out["false_positives"]), 3) if tp + out["false_positives"] else None
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=int, default=120)
    ap.add_argument("--settle", type=int, default=12, help="skip labels that ended in the last N minutes")
    a = ap.parse_args()
    r = main(a.minutes, a.settle)
    print(json.dumps(r, indent=1))
    results_path().mkdir(parents=True, exist_ok=True)
    (results_path() / "accuracy.json").write_text(json.dumps(r, indent=1))
