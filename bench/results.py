"""Writes docs/RESULTS.md from the JSON files the bench scripts left in docs/results/.

Only measured numbers go in. A drill that has not been run shows as "not run".

    python3 bench/results.py
"""
from __future__ import annotations

import json
import time

from tarang import ROOT, ch, results_path


def load(name: str):
    p = results_path() / f"{name}.json"
    return json.loads(p.read_text()) if p.exists() else None


def ms(v) -> str:
    return "–" if v is None else f"{v:,.0f} ms"


def main() -> str:
    out = ["# TARANG: measured results", "",
           f"Generated {time.strftime('%Y-%m-%d %H:%M %Z')} by `bench/results.py` from the JSON in `docs/results/`.",
           "Machine: MacBook (Apple Silicon), Docker Desktop with an 8 GB VM, slim mode (5,000 devices, "
           "Flink parallelism 2). Re-run any section with the `make` target named in its heading.", ""]

    lat = load("latency")
    out += ["## Latency (`make latency`)", ""]
    if lat:
        g, f, m = lat["grid_alert_trigger_to_kafka"], lat["fault_start_to_alert"], lat["minute_close_to_kafka"]
        out += ["| Stage | n | p50 | p95 | p99 | max |", "|---|---:|---:|---:|---:|---:|",
                f"| PMU sample that completes a rule → event in Kafka | {g.get('n')} | {ms(g.get('p50_ms'))} | {ms(g.get('p95_ms'))} | {ms(g.get('p99_ms'))} | {ms(g.get('max_ms'))} |",
                f"| Injected grid fault starts → first event in Kafka | {f.get('n')} | {ms(f.get('p50_ms'))} | {ms(f.get('p95_ms'))} | – | {ms(f.get('max_ms'))} |",
                f"| Minute ends → its totals in Kafka | {m.get('n')} | {ms(m.get('p50_ms'))} | – | {ms(m.get('p99_ms'))} | – |",
                "", "The fault-to-event time includes the rule itself: 5 consecutive 100 ms samples for frequency, 3 for a sag. "
                "Minute totals wait for the 10 s watermark by design.", ""]
    else:
        out += ["not run", ""]

    acc = load("accuracy")
    out += ["## Detection accuracy (`make accuracy`)", ""]
    if acc:
        out += [f"Over {acc['window_minutes']} minutes: **{acc['detected']} of {acc['labels']}** injected faults detected "
                f"(recall {acc['recall']}), **{acc['false_positives']}** false positives (precision {acc['precision']}).", "",
                "| Fault | Injected | Detected | Recall | Median time to detect |", "|---|---:|---:|---:|---:|"]
        for k, v in acc["by_fault"].items():
            t = "–" if v["median_time_to_detect_s"] is None else f"{v['median_time_to_detect_s']} s"
            out.append(f"| {k} | {v['labels']} | {v['detected']} | {v['recall']} | {t} |")
        if acc.get("unlabelled_but_confirmed_by_data"):
            out += ["", "Transformer events with no injected fault behind them, confirmed by the minute data (real "
                    "overloads from depot charging, for example): " +
                    ", ".join(f"{k} {v}" for k, v in acc["unlabelled_but_confirmed_by_data"].items())]
        if acc["false_positives_by_type"]:
            out += ["", "False positives by type: " + ", ".join(f"{k} {v}" for k, v in acc["false_positives_by_type"].items())]
        out += ["", "Bypass detection needs a warm-up (3 windows of 3 min) and two low windows, so it takes ~6 min by design.", ""]
    else:
        out += ["not run", ""]

    comp = load("completeness")
    out += ["## No loss, no duplicates (`python3 bench/completeness.py`)", ""]
    if comp:
        out += [f"{comp['minutes']} consecutive closed minutes: {comp['readings']:,} readings counted, "
                f"{comp['expected']:,} expected (12 per meter per minute). Missing **{comp['missing']}**, extra **{comp['extra']}**. "
                f"{comp['corrected_minutes']} of those minutes were completed by late data.", ""]
    else:
        out += ["not run", ""]

    late = load("late_data")
    out += ["## Late data (`make late-data`)", ""]
    if late:
        out += [f"Gateway {late['gateway']} ({late['meters']} meters on {late['transformer']}) went offline for "
                f"{late['offline_minutes']} min. While offline, {late['readings_missing_while_offline']:,} readings were missing from "
                f"{late['affected_minutes']} minutes that had already been published. After the burst upload, "
                f"**{late['minutes_exact_after_upload']} of {late['affected_minutes']}** minutes were exact again "
                f"(max revision {late['max_revision']}, readings too late to correct: {late['too_late_readings']}).", ""]
    else:
        out += ["not run", ""]

    rec = ch("SELECT * FROM tarang.reconciliation ORDER BY run_at DESC LIMIT 1")
    out += ["## Lakehouse vs serving layer (`make reconcile`)", ""]
    if rec:
        r = rec[0]
        out += [f"Latest run {r['run_at']}: {r['rows_lake']:,} transformer-minutes in Paimon, {r['rows_serving']:,} in ClickHouse, "
                f"{r['mismatched']} mismatched, max difference {r['max_abs_diff']} kWh, total {r['kwh_lake']:,.3f} kWh on both sides.", ""]
    else:
        out += ["not run", ""]

    sc = load("smart_charging")
    out += ["## Smart charging (`make smart-charging`)", ""]
    if sc:
        out += [f"Transformer {sc['transformer']} ({sc['note']}) was overloaded for {sc['overload_minutes']} min by a heat wave "
                f"plus every depot vehicle plugging in at once. Peak loading **{sc['peak_loading_pct']}%** of its rating. "
                f"Overload alarm after {sc['alarm_after_s']} s; first cap ({sc['first_cap_kw']} kW per charger) reached Kafka "
                f"after **{sc['first_cap_after_s']} s**. With the cap in force the loading averaged "
                f"**{sc['loading_with_cap_pct']}%** (max {sc['max_loading_with_cap_pct']}%). Released afterwards: "
                f"{'yes' if sc['released'] else 'no'} ({sc['commands']} commands).", "",
                "| Minute | Loading | EV power | Lowest voltage |", "|---|---:|---:|---:|"]
        for m in sc["minutes"]:
            out.append(f"| {time.strftime('%H:%M', time.localtime(m['ts'] / 1000))} | {m['loading_pct']}% | {m['ev_kw']} kW | {m['min_v']} V |")
        out.append("")
    else:
        out += ["not run", ""]

    sp = load("savepoint_drill")
    out += ["## Savepoint upgrade (`make savepoint`)", ""]
    if sp:
        c = sp["completeness_around_restart"]
        out += [f"Stopped with a savepoint in {sp['savepoint_ms']:,} ms, redeployed with a rule change ({sp['rule_change']}), "
                f"running again after **{sp['stop_to_running_s']} s**. {sp['sessions_spanning_restart']} EV sessions started before "
                f"the stop and finished after it, keeping their start time (average {sp['spanning_avg_minutes']} min, "
                f"{sp['spanning_avg_kwh']} kWh). Minutes around the restart: missing {c.get('missing')}, extra {c.get('extra')}.", ""]
    else:
        out += ["not run", ""]

    chaos = load("chaos")
    out += ["## Chaos drills (`make chaos`)", ""]
    if chaos:
        out += ["| Drill | Fresh data again after | Readings missing | Readings extra |", "|---|---:|---:|---:|"]
        for k, v in chaos.items():
            c = v["completeness"]
            out.append(f"| {k} | {v['recovered_s']} s | {c.get('missing')} | {c.get('extra')} |")
        out.append("")
    else:
        out += ["not run", ""]

    cm = load("community")
    out += ["## Public-charger check-in pipeline (`python3 bench/community.py`)", ""]
    if cm:
        l, t, o, tp_, sv = cm["latency_sse"], cm["trust_filter"], cm["outage"], cm["throughput"], cm["server_side_api_to_status_topic"]
        out += [f"Measured {cm['measured_at']} with synthetic bench stations (deleted afterwards).", "",
                "| Measurement | Result |", "|---|---|",
                f"| Check-in POST → new station state over SSE ({l['received']}/{l['sent']}) | p50 **{l['p50_ms']} ms**, p95 {l['p95_ms']} ms, p99 {l['p99_ms']} ms |",
                f"| API accepted → Flink result in Kafka (n={sv['n']}) | p50 {sv['p50_ms']:.0f} ms, p99 {sv['p99_ms']:.0f} ms |",
                f"| Trust filter | impossible travel {t['impossible_travel_rejected']}/{t['expected_travel']} rejected, bursts {t['burst_rejected']}/{t['expected_burst']} rejected |",
                f"| Outage: second broken report → DOWN alert on the map | {o['down_alert_after_second_report_ms']} ms; recovery alert {o['recovered_alert_ms']} ms |",
                f"| Throughput, {tp_['workers']} concurrent clients | **{tp_['accepted_per_s']:,} check-ins/s** accepted (Kafka acks), all {tp_['statuses_in_clickhouse']:,} states in ClickHouse {tp_['drain_s']} s later |",
                ""]
    else:
        out += ["not run", ""]

    tp = load("throughput")
    out += ["## Throughput (`make throughput`)", ""]
    if tp:
        out += [f"{tp['machine']}. Highest rate Flink kept up with: **{tp['max_sustained_records_per_s']:,} records/s**. "
                f"{tp.get('note', '')}.", "", f"_{tp.get('provenance', '')}_", "",
                "| Reporting interval | Produced/s | Into Flink/s | Backlog growth | Kept up |", "|---|---:|---:|---:|---|"]
        for s in tp["steps"]:
            out.append(f"| {s['interval']} | {s['produced_per_s']:,} | {s['consumed_per_s']:,} | "
                       f"{s['backlog_growth']:,} | {'yes' if s['keeping_up'] else 'no'} |")
        out.append("")
    else:
        out += ["not run", ""]
    return "\n".join(out)


def headline() -> str:
    """The short table at the top of the README. Only rows whose drill has been run."""
    rows = []
    lat, acc, comp, late = load("latency"), load("accuracy"), load("completeness"), load("late_data")
    sp, chaos, tp = load("savepoint_drill"), load("chaos"), load("throughput")
    if lat and lat["grid_alert_trigger_to_kafka"].get("n"):
        g = lat["grid_alert_trigger_to_kafka"]
        f = lat["fault_start_to_alert"]
        rows.append(("Grid alarm: completing PMU sample → event in Kafka",
                     f"p50 **{g['p50_ms']:.0f} ms**, p99 **{g['p99_ms']:.0f} ms** (n={g['n']})"))
        if f.get("n"):
            rows.append(("Injected grid fault → first alarm (includes the 3–5 sample rule)",
                         f"p50 **{f['p50_ms']:.0f} ms**, max {f['max_ms']:.0f} ms (n={f['n']})"))
    if acc and acc.get("labels"):
        rows.append(("Detection against injected faults",
                     f"**{acc['detected']}/{acc['labels']}** detected (recall {acc['recall']}), "
                     f"{acc['false_positives']} false positives (precision {acc['precision']}) over {acc['window_minutes']} min"))
    if comp and comp.get("minutes"):
        rows.append(("Readings per closed minute vs expected (12 per meter)",
                     f"**{comp['readings']:,} / {comp['expected']:,}** over {comp['minutes']} min: "
                     f"{comp['missing']} missing, {comp['extra']} duplicated"))
    if late:
        rows.append(("Gateway offline, then burst upload",
                     f"{late['offline_minutes']} min outage → **{late['minutes_exact_after_upload']}/{late['affected_minutes']}** "
                     f"affected minutes exact after correction"))
    rec = ch("SELECT * FROM tarang.reconciliation ORDER BY run_at DESC LIMIT 1")
    if rec:
        r = rec[0]
        rows.append(("Paimon lakehouse vs ClickHouse", f"{r['rows_lake']:,} transformer-minutes, **{r['mismatched']} mismatched**"))
    cm = load("community")
    if cm:
        rows.append(("Driver check-in → updated charger status on every open map",
                     f"p50 **{cm['latency_sse']['p50_ms']} ms**, p99 {cm['latency_sse']['p99_ms']} ms; "
                     f"{cm['throughput']['accepted_per_s']:,} check-ins/s"))
    sc = load("smart_charging")
    if sc and sc.get("first_cap_after_s") is not None:
        rows.append(("Smart charging on an overloaded depot transformer",
                     f"peak {sc['peak_loading_pct']}% → cap after **{sc['first_cap_after_s']} s** → "
                     f"**{sc['loading_with_cap_pct']}%** average with the cap"))
    if sp:
        c = sp["completeness_around_restart"]
        rows.append(("Savepoint upgrade with a rule change",
                     f"back in **{sp['stop_to_running_s']} s**, {sp['sessions_spanning_restart']} EV sessions kept across it, "
                     f"{c.get('missing')} readings lost, {c.get('extra')} duplicated"))
    if chaos:
        for k, v in chaos.items():
            c = v["completeness"]
            what = {"kafka": "Kafka broker restarted", "bridge": "MQTT bridge killed for 30 s", "taskmanager": "Flink TaskManager killed"}.get(k, k)
            rows.append((f"Chaos: {what}", f"fresh data after **{v['recovered_s']} s**, {c.get('missing')} lost, {c.get('extra')} duplicated"))
    if tp:
        rows.append(("Throughput on the laptop (parallelism 2)", f"keeps up at **{tp['max_sustained_records_per_s']:,} readings/s**; "
                     f"drains backlog at up to {tp.get('peak_drain_records_per_s', 0):,}/s"))
    if not rows:
        return ""
    lines = ["## Measured (slim mode, one laptop)", "", "| | Result |", "|---|---|"]
    lines += [f"| {a} | {b} |" for a, b in rows]
    lines += ["", "Details and method: [docs/RESULTS.md](docs/RESULTS.md)."]
    return "\n".join(lines)


if __name__ == "__main__":
    md = main()
    (ROOT / "docs" / "RESULTS.md").write_text(md + "\n")
    readme = ROOT / "README.md"
    text = readme.read_text()
    a, b = "<!-- RESULTS:START -->", "<!-- RESULTS:END -->"
    if a in text and b in text:
        text = text[: text.index(a) + len(a)] + "\n" + headline() + "\n" + text[text.index(b):]
        readme.write_text(text)
    print(md)
