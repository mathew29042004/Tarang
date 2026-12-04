import { useEffect, useMemo, useState } from "react";
import {
  EVENT_LABEL, ack, fromStream, get,
  type Charging, type EvRow, type Forecast, type Outages, type Gateways, type GridEvent, type Overview, type Pipeline, type Substation,
  type SubstationDetail, type TransformerRow,
} from "./api";
import { LineChart } from "./LineChart";
import { MapView } from "./MapView";
import { Finder } from "./finder/Finder";

const usePoll = <T,>(path: string | null, ms: number): T | null => {
  const [v, setV] = useState<T | null>(null);
  useEffect(() => {
    if (!path) { setV(null); return; }
    let live = true;
    const tick = () => get<T>(path).then((x) => live && setV(x)).catch(() => {});
    tick();
    const id = setInterval(tick, ms);
    return () => { live = false; clearInterval(id); };
  }, [path, ms]);
  return v;
};

const useDark = () => {
  const q = window.matchMedia("(prefers-color-scheme: dark)");
  const [dark, setDark] = useState(q.matches);
  useEffect(() => {
    const f = (e: MediaQueryListEvent) => setDark(e.matches);
    q.addEventListener("change", f);
    return () => q.removeEventListener("change", f);
  }, [q]);
  return dark;
};

const fmt = (v: number | null | undefined, d = 1) => (v == null || Number.isNaN(v) ? "–" : v.toFixed(d));
const ago = (ms: number) => {
  const s = Math.max(0, Math.round((Date.now() - ms) / 1000));
  return s < 60 ? `${s}s ago` : s < 3600 ? `${Math.floor(s / 60)}m ago` : `${Math.floor(s / 3600)}h ago`;
};
const sevIcon: Record<string, string> = { critical: "▲", major: "◆", minor: "●" };

export function App() {
  const dark = useDark();
  const [page, setPage] = useState<"grid" | "chargers">(
    () => (window.location.hash === "#chargers" ? "chargers" : "grid"));
  useEffect(() => { window.location.hash = page === "chargers" ? "chargers" : ""; }, [page]);
  const overview = usePoll<Overview>("/api/overview", 5000);
  const subs = usePoll<Substation[]>("/api/substations", 5000) ?? [];
  const pipeline = usePoll<Pipeline>("/api/pipeline", 5000);
  const ev = usePoll<EvRow[]>("/api/ev", 15000) ?? [];
  const dts = usePoll<TransformerRow[]>("/api/transformers", 5000) ?? [];
  const charging = usePoll<Charging>("/api/charging", 3000);
  const gateways = usePoll<Gateways>("/api/gateways", 30000);
  const outages = usePoll<Outages>("/api/outages", 3000);
  const forecast = usePoll<Forecast>("/api/forecast", 30000);
  const [acked, setAcked] = useState<Set<string>>(new Set());
  const [hideAcked, setHideAcked] = useState(false);
  const initialEvents = usePoll<GridEvent[]>("/api/events?limit=60", 60000);
  const [events, setEvents] = useState<GridEvent[]>([]);
  const [live, setLive] = useState(false);
  const [selected, setSelected] = useState<string | null>(null);
  const detail = usePoll<SubstationDetail>(selected ? `/api/substations/${selected}` : null, 5000);
  const [, force] = useState(0);

  useEffect(() => { if (initialEvents) setEvents((cur) => merge(cur, initialEvents)); }, [initialEvents]);
  useEffect(() => {
    const es = new EventSource("/api/stream");
    es.onopen = () => setLive(true);
    es.onerror = () => setLive(false);
    es.addEventListener("grid", (m) => {
      const e = fromStream(JSON.parse((m as MessageEvent).data));
      setEvents((cur) => merge(cur, [e]));
    });
    const t = setInterval(() => force((x) => x + 1), 2000); // refresh "x s ago" and map flashes
    return () => { es.close(); clearInterval(t); };
  }, []);

  const series = overview?.series ?? [];
  const loadWithForecast = useMemo(() => {
    const pts = forecast?.points ?? [];
    if (!series.length || !pts.length) return series;
    const last = series[series.length - 1];
    return [...series, { ts: last.ts, forecast_mw: last.load_mw } as never,
            ...pts.map((p) => ({ ts: p.ts, forecast_mw: p.forecast_mw }) as never)];
  }, [series, forecast]);
  const lastMin = series[series.length - 1];
  const freq = overview?.frequency ?? [];
  const lastF = freq[freq.length - 1];
  const fOut = lastF && (lastF.f < 49.9 || lastF.f > 50.05);
  const h = pipeline?.health;
  const colors = useMemo(() => dark
    ? { load: "#3987e5", solar: "#d95926", import: "#199e70", freq: "#3987e5" }
    : { load: "#2a78d6", solar: "#eb6834", import: "#1baf7a", freq: "#2a78d6" }, [dark]);

  return (
    <div className="app">
      <header>
        <div className="brand">
          <h1>TARANG</h1>
          <span className="sub">Live grid and EV-charging telemetry · Tamil Nadu (simulated)</span>
        </div>
        <nav className="tabs" aria-label="Pages">
          <button className={page === "grid" ? "on" : ""} onClick={() => setPage("grid")}>Grid control room</button>
          <button className={page === "chargers" ? "on" : ""} onClick={() => setPage("chargers")}>Find a charger</button>
        </nav>
        <div className={`live ${live ? "on" : ""}`}>{live ? "● live" : "○ connecting"}</div>
      </header>
      {page === "chargers" ? <Finder dark={dark} /> : <>

      <section className="tiles">
        <Tile label="Consumer load" value={fmt(lastMin?.load_mw, 2)} unit="MW" note="last closed minute" />
        <Tile label="Rooftop solar" value={fmt(lastMin?.solar_mw, 2)} unit="MW"
              note={lastMin && lastMin.load_mw > 0 ? `${((100 * lastMin.solar_mw) / lastMin.load_mw).toFixed(0)}% of load` : ""} />
        <Tile label="Grid import" value={fmt(lastMin?.import_mw, 2)} unit="MW" note={`export ${fmt(lastMin?.export_mw, 2)} MW`} />
        <Tile label="Frequency" value={fmt(lastF?.f, 3)} unit="Hz" status={fOut ? "critical" : undefined}
              note={fOut ? "outside 49.90–50.05 Hz" : "within band"} />
        <Tile label="Events, last hour" value={String(overview?.counts?.events_1h ?? "–")}
              note={`${overview?.counts?.meters ?? "–"} meters · ${overview?.counts?.chargers ?? "–"} chargers`} />
        <Tile label="Customers without power" value={String(outages?.customers_affected ?? 0)}
              status={(outages?.customers_affected ?? 0) > 0 ? "critical" : undefined}
              note={(outages?.outages ?? []).length ? outages!.outages.map((o) => o.name).join(", ") : "no substation out"} />
      </section>

      <main>
        <div className="left">
          <div className="card map-card">
            <MapView substations={subs} flashes={events} selected={selected} onSelect={setSelected} dark={dark} />
            <div className="map-legend">
              <span><i className="ring ok" />Substation (area = load)</span>
              <span><i className="ring warning" />Events in last 30 min</span>
              <span><i className="ring critical" />Critical</span>
            </div>
          </div>
          <div className="card">
            <h2>State-wide load and solar</h2>
            <p className="muted small">Dashed: next 30 minutes forecast (Holt smoothing);
              its 15-minute-ahead error on this history is {forecast?.mape_15m_pct != null ? `${forecast.mape_15m_pct}% MAPE` : "not known yet"}.</p>
            <LineChart data={loadWithForecast} unit="MW" digits={2}
                       series={[{ key: "load_mw", label: "Load", color: colors.load },
                                { key: "solar_mw", label: "Solar", color: colors.solar },
                                { key: "forecast_mw", label: "Forecast", color: colors.load, dashed: true }]} />
          </div>
          <div className="card">
            <h2>Most loaded transformers</h2>
            <p className="muted small">Load through each distribution transformer as a share of its rating, last closed minute.</p>
            <ul className="bars">
              {dts.map((t) => {
                const st = t.loading_pct > 100 ? "critical" : t.loading_pct > 80 ? "warning" : "ok";
                return (
                  <li key={t.id} className={`bar-${st}`}>
                    <span className="bar-label">{t.id}<span className="muted small"> · {t.kva} kVA{t.chargers ? ` · ${t.chargers} EV` : ""}</span></span>
                    <span className="bar-track"><span className="bar-fill" style={{ width: `${Math.min(100, Math.max(0, t.loading_pct)) }%` }} /></span>
                    <span className="bar-value">{fmt(t.loading_pct, 0)}%{st === "critical" ? " ▲" : ""}</span>
                    <span className="bar-note muted small">{t.cap_kw > 0 ? `EV capped ${t.cap_kw} kW` : t.ev_kw > 0 ? `EV ${fmt(t.ev_kw, 0)} kW` : ""}</span>
                  </li>
                );
              })}
              {dts.length === 0 && <li className="muted">Waiting for the first closed minute…</li>}
            </ul>
          </div>
          <div className="card">
            <h2>Grid frequency (PMU, 1-s)</h2>
            <LineChart data={freq} unit="Hz" digits={3} timeFormat="second" height={150}
                       band={{ lo: 49.9, hi: 50.05, label: "operating band" }}
                       series={[{ key: "f", label: "Frequency", color: colors.freq }]} />
          </div>
        </div>

        <div className="right">
          {selected && (
            <div className="card">
              <div className="card-head">
                <h2>{detail?.info?.name ?? selected}</h2>
                <button onClick={() => setSelected(null)} aria-label="Close">×</button>
              </div>
              <p className="muted">{detail?.info?.city} · {detail?.info?.nominal_kv} kV · {detail?.transformers?.length ?? 0} transformers reporting</p>
              <LineChart data={detail?.series ?? []} unit="kW" height={150}
                         series={[{ key: "load_kw", label: "Load", color: colors.load },
                                  { key: "solar_kw", label: "Solar", color: colors.solar }]} />
              <table>
                <thead><tr><th>Transformer</th><th>kVA</th><th>Loading</th><th>EV kW</th><th>Solar kW</th><th>Voltage</th><th>Revision</th></tr></thead>
                <tbody>
                  {(detail?.transformers ?? []).slice(0, 8).map((t) => (
                    <tr key={t.id}><td>{t.id}</td><td>{t.kva}</td><td>{fmt(t.loading_pct, 0)}%{t.loading_pct > 100 ? " ▲" : ""}</td>
                      <td>{fmt(t.ev_kw)}</td><td>{fmt(t.solar_kw)}</td>
                      <td>{fmt(t.min_v, 0)}–{fmt(t.max_v, 0)} V{t.min_v < 216.2 || t.max_v > 243.8 ? " ▲" : ""}</td>
                      <td>{t.revision > 0 ? `corrected ×${t.revision}` : "on time"}</td></tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}

          <div className="card">
            <h2>Smart charging</h2>
            <p className="muted small">
              When a transformer with chargers behind it overloads, Flink caps those chargers so the total fits in 85% of
              the rating, and lifts the cap once the load is back below 75%.
              {charging ? ` Last hour: ${charging.last_hour.engaged ?? 0} engaged, ${charging.last_hour.released ?? 0} released.` : ""}
            </p>
            <table>
              <thead><tr><th>Transformer</th><th>Cap per charger</th><th>Loading</th><th>Chargers</th><th>Since</th></tr></thead>
              <tbody>
                {(charging?.active ?? []).map((c) => (
                  <tr key={c.transformer_id}><td>{c.transformer_id}</td><td>{c.limit_kw} kW</td><td>{fmt(c.loading_pct, 0)}%</td>
                    <td>{c.chargers}</td><td>{ago(c.since_ms)}</td></tr>
                ))}
                {(charging?.active ?? []).length === 0 && <tr><td colSpan={5} className="muted">No caps in force.</td></tr>}
              </tbody>
            </table>
          </div>

          <div className="card feed">
            <div className="card-head">
              <h2>Live events</h2>
              <a className="small" href="/api/events.csv">Download 24 h as CSV</a>
              <label className="small muted"><input type="checkbox" checked={hideAcked} onChange={(x) => setHideAcked(x.target.checked)} /> hide acknowledged</label>
            </div>
            <ul>
              {events.filter((e) => !(hideAcked && (e.acked || acked.has(e.event_id)))).slice(0, 40).map((e) => {
                const isAcked = Boolean(e.acked) || acked.has(e.event_id);
                return (
                <li key={e.event_id} className={`sev-${e.severity}${isAcked ? " acked" : ""}`}>
                  <span className="sev" aria-label={e.severity}>{sevIcon[e.severity] ?? "●"} {e.severity}</span>
                  <div>
                    <b>{EVENT_LABEL[e.type] ?? e.type}</b>
                    <span className="muted"> · {e.entity_id}{e.substation_name ? ` · ${e.substation_name}` : ""}</span>
                    <div className="muted small">{e.detail} · {ago(e.detected_ms)} · detected in {Math.max(0, e.detected_ms - e.trigger_ms)} ms</div>
                  </div>
                  <button className="ack" disabled={isAcked}
                          onClick={() => ack(e.event_id).then((ok) => ok && setAcked((s) => new Set(s).add(e.event_id)))}>
                    {isAcked ? "✓ acknowledged" : "Acknowledge"}
                  </button>
                </li>
                );
              })}
              {events.length === 0 && <li className="muted">No events yet. Faults are injected every ~40 s.</li>}
            </ul>
          </div>

          <div className="card">
            <h2>Pipeline health</h2>
            <dl className="health">
              <dt>Minute totals lag</dt><dd>{h && h.minute_lag_ms < 86_400_000 ? `${(h.minute_lag_ms / 1000).toFixed(0)} s` : "–"}</dd>
              <dt>PMU lag</dt><dd>{h && h.pmu_lag_ms < 86_400_000 ? `${(h.pmu_lag_ms / 1000).toFixed(1)} s` : "–"}</dd>
              <dt>Grid alert latency p50 / p99</dt><dd>{h ? `${fmt(h.grid_alert_p50_ms, 0)} / ${fmt(h.grid_alert_p99_ms, 0)} ms` : "–"}</dd>
              <dt>Minutes corrected by late data (3 h)</dt><dd>{h?.corrected_minutes_3h ?? "–"}</dd>
              <dt>Readings too late to correct (1 d)</dt><dd>{h?.too_late_1d ?? "–"}</dd>
              <dt>Dead letters (1 d)</dt><dd>{h?.dead_letters_1d ?? "–"}</dd>
              <dt>Faults injected (1 h)</dt><dd>{h?.faults_injected_1h ?? "–"}</dd>
              <dt>Last Flink checkpoint</dt><dd className={(pipeline?.checkpoint?.last_age_s ?? 0) > 120 ? "warn-text" : ""}>{pipeline?.checkpoint?.available
                ? `${Math.round(pipeline.checkpoint.last_age_s ?? 0)} s ago (${pipeline.checkpoint.failed ?? 0} failed since start)`
                : "Flink not reachable"}</dd>
            </dl>
          </div>

          <div className="card">
            <h2>AMI read success</h2>
            <p className="muted small">Readings received ÷ readings expected (12 per meter per minute), last hour.
              State-wide: <b>{gateways ? `${fmt(gateways.overall.read_success_pct, 2)}%` : "–"}</b></p>
            <table>
              <thead><tr><th>Data concentrator</th><th>Meters</th><th>Read success</th></tr></thead>
              <tbody>
                {(gateways?.worst ?? []).slice(0, 6).map((g) => (
                  <tr key={g.gateway}><td>{g.gateway}</td><td>{g.meters}</td>
                    <td>{fmt(g.read_success_pct, 2)}%{g.read_success_pct < 98 ? " ▲" : ""}</td></tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="card">
            <h2>EV charging, last hour</h2>
            <table>
              <thead><tr><th>Site</th><th>Sessions</th><th>kWh</th><th>Avg kWh</th><th>Avg min</th></tr></thead>
              <tbody>
                {ev.map((r) => (
                  <tr key={r.site_type}><td>{r.site_type || "unknown"}</td><td>{r.sessions}</td><td>{fmt(r.energy_kwh)}</td>
                    <td>{fmt(r.avg_kwh)}</td><td>{fmt(r.avg_minutes)}</td></tr>
                ))}
                {ev.length === 0 && <tr><td colSpan={5} className="muted">No completed sessions yet.</td></tr>}
              </tbody>
            </table>
          </div>
        </div>
      </main>
      </>}
      <footer className="muted small">
        Synthetic data. Not affiliated with TNPDCL, TANGEDCO or Grid-India. Map © OpenFreeMap, OpenStreetMap contributors.
      </footer>
    </div>
  );
}

function merge(cur: GridEvent[], add: GridEvent[]): GridEvent[] {
  const seen = new Map(cur.map((e) => [e.event_id, e]));
  for (const e of add) seen.set(e.event_id, e); // at-least-once delivery: de-duplicate on event_id
  return [...seen.values()].sort((a, b) => b.detected_ms - a.detected_ms).slice(0, 200);
}

function Tile({ label, value, unit, note, status }: { label: string; value: string; unit?: string; note?: string; status?: string }) {
  return (
    <div className={`tile ${status ?? ""}`}>
      <div className="tile-label">{label}</div>
      <div className="tile-value">{value}{unit && <span className="unit"> {unit}</span>}</div>
      <div className="tile-note">{status === "critical" && "▲ "}{note}</div>
    </div>
  );
}
