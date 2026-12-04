import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import * as maplibregl from "maplibre-gl";
import { get } from "../api";
import { VEHICLES, compatibility, estimate, realRangeKm, type Vehicle } from "./vehicles";
import { circle, haversineKm, placeAlong, plan, route, type LonLat, type Plan, type Route } from "./trip";
import { openNow } from "./hours";
import { conditionsAlong, type Conditions } from "./conditions";
import { ChargeTimer, startSession, type Session } from "./session";

// ------------------------------------------------------------------ data types

type Connector = { type: string; power_kw: number; count: number };
export type Station = {
  id: string; source: string; name: string; operator: string; lat: number; lon: number; state: string;
  address: string; connectors: string; max_power_kw: number; points: number; dc: number; vehicles: string;
  battery_swapping: number; access: string; fee: string; opening_hours: string; payment: string; phone: string;
  website: string; status: string; last_verified: string; matched_id?: string;
};
type Payload = { stations: Station[]; sources: { source: string; last_run: string; last_error: string; stations: number }[] };
// Station health as the Flink job computed it (community.station_status.v1 / tarang.station_status).
type Live = { station_id: string; state: "ok" | "busy" | "suspect" | "down"; last_status: string; last_ms: number;
  last_wait_min: number; reliability: number; evidence: number; expected_wait_min: number; down_since_ms: number;
  checkins: number; distinct_reporters: number };
type ChargerAlert = { type: string; station_id: string; start_ms: number; detected_ms: number; value: number; detail: string };
const num = (x: unknown) => Number(x ?? 0);
const normLive = (r: Record<string, unknown>): Live => ({
  station_id: String(r.station_id), state: (r.state as Live["state"]) || "ok", last_status: String(r.last_status ?? ""),
  last_ms: num(r.last_ms), last_wait_min: num(r.last_wait_min), reliability: num(r.reliability), evidence: num(r.evidence),
  expected_wait_min: num(r.expected_wait_min), down_since_ms: num(r.down_since_ms), checkins: num(r.checkins),
  distinct_reporters: num(r.distinct_reporters) });
const STATE_LABEL: Record<string, string> = { ok: "Working", busy: "Queue", suspect: "Reported broken (1 driver)", down: "Down" };
type Detail = { checkins: { status: string; wait_min: number; connector: string; comment: string; at_ms: number }[];
  nearby: { category: string; name: string; distance_m: number }[] };
type Hex = { h3: string; stations: number; dc: number; max_kw: number; boundary: [number, number][] };
type Desert = { lat: number; lon: number; state: string; km_to_dc: number; km_to_any: number };
type Dest = { lat: number; lon: number; name: string };
export type TripState = { dest: Dest | null; route: Route | null; plan: Plan | null; busy: boolean; error: string;
  liveConditions: boolean; cond: Conditions | null; flatPlan: Plan | null };
type Pos = { lat: number; lon: number; accuracy: number; source: "gps" | "manual" };

const CITIES: { name: string; lat: number; lon: number }[] = [
  { name: "Chennai", lat: 13.0827, lon: 80.2707 }, { name: "Coimbatore", lat: 11.0168, lon: 76.9558 },
  { name: "Madurai", lat: 9.9252, lon: 78.1198 }, { name: "Tiruchirappalli", lat: 10.7905, lon: 78.7047 },
  { name: "Salem", lat: 11.6643, lon: 78.146 }, { name: "Tirunelveli", lat: 8.7139, lon: 77.7567 },
  { name: "Vellore", lat: 12.9165, lon: 79.1325 }, { name: "Kanyakumari", lat: 8.0883, lon: 77.5385 },
  { name: "Ooty", lat: 11.4102, lon: 76.695 }, { name: "Bengaluru", lat: 12.9716, lon: 77.5946 },
  { name: "Mysuru", lat: 12.2958, lon: 76.6394 }, { name: "Mangaluru", lat: 12.9141, lon: 74.856 },
  { name: "Hubballi", lat: 15.3647, lon: 75.124 }, { name: "Kochi", lat: 9.9312, lon: 76.2673 },
  { name: "Thiruvananthapuram", lat: 8.5241, lon: 76.9366 }, { name: "Kozhikode", lat: 11.2588, lon: 75.7804 },
  { name: "Thrissur", lat: 10.5276, lon: 76.2144 }, { name: "Munnar", lat: 10.0889, lon: 77.0595 },
  { name: "Hyderabad", lat: 17.385, lon: 78.4867 }, { name: "Warangal", lat: 17.9689, lon: 79.5941 },
  { name: "Visakhapatnam", lat: 17.6868, lon: 83.2185 }, { name: "Vijayawada", lat: 16.5062, lon: 80.648 },
  { name: "Tirupati", lat: 13.6288, lon: 79.4192 }, { name: "Puducherry", lat: 11.9416, lon: 79.8083 },
];

const STYLE_LIGHT = "https://tiles.openfreemap.org/styles/positron";
const STYLE_DARK = "https://tiles.openfreemap.org/styles/dark";
const FAV_KEY = "tarang.favourites";
const VEH_KEY = "tarang.vehicle";

const km = (a: { lat: number; lon: number }, b: { lat: number; lon: number }) => haversineKm([a.lon, a.lat], [b.lon, b.lat]);
const conns = (s: Station): Connector[] => { try { return JSON.parse(s.connectors) as Connector[]; } catch { return []; } };
const ago = (ms: number) => {
  const m = Math.round((Date.now() - ms) / 60000);
  return m < 1 ? "just now" : m < 60 ? `${m} min ago` : m < 1440 ? `${Math.round(m / 60)} h ago` : `${Math.round(m / 1440)} d ago`;
};
const fmtMin = (m: number) => (m < 60 ? `${Math.round(m)} min` : `${Math.floor(m / 60)} h ${Math.round(m % 60)} min`);
const STATUS_LABEL: Record<string, string> = { working: "Working", broken: "Not working", busy: "All plugs busy", waiting: "Had to wait" };

function explainGeoError(code: number | "insecure" | "unsupported"): string {
  if (code === "unsupported") return "This browser cannot share a location. Pick a city or click the map instead.";
  if (code === "insecure") return "Browsers only share location with secure pages. Open http://localhost:8080 (not an IP address) or use HTTPS. Meanwhile, pick a city or click the map.";
  if (code === 1) return "Location is blocked. Allow it for this page (location icon in the address bar or the site settings) and turn on System Settings → Privacy & Security → Location Services for your browser. Or pick a city or click the map.";
  if (code === 2) return "Your Mac could not work out where you are (Location Services needs Wi-Fi switched on). Pick a city or click the map instead.";
  return "Finding your location took too long. Try again, or pick a city or click the map.";
}

const googleDirections = (dest: Station, from: Pos | null) => {
  const q = new URLSearchParams({ api: "1", destination: `${dest.lat},${dest.lon}`, travelmode: "driving" });
  if (from) q.set("origin", `${from.lat},${from.lon}`);
  return `https://www.google.com/maps/dir/?${q.toString()}`;
};
const ocmLink = (id?: string) => id?.startsWith("ocm:") ? `https://map.openchargemap.io/?id=${id.slice(4)}` : "";
const osmLink = (id: string) => id.startsWith("osm:") ? `https://www.openstreetmap.org/${id.slice(4)}` :
  id.startsWith("ocm:") ? `https://map.openchargemap.io/?id=${id.slice(4)}` : "";

// ------------------------------------------------------------------ page

export function Finder({ dark }: { dark: boolean }) {
  const [data, setData] = useState<Payload | null>(null);
  const [live, setLive] = useState<Map<string, Live>>(new Map());
  const [deserts, setDeserts] = useState<Desert[]>([]);
  const [showDeserts, setShowDeserts] = useState(false);
  const [pos, setPos] = useState<Pos | null>(null);
  const [geoMsg, setGeoMsg] = useState("");
  const [selected, setSelected] = useState<Station | null>(null);
  const [tab, setTab] = useState<"near" | "trip" | "net">("near");
  const [pick, setPick] = useState<"here" | "dest">("here");
  const [favs, setFavs] = useState<Set<string>>(() => new Set(JSON.parse(localStorage.getItem(FAV_KEY) ?? "[]")));
  const [veh, setVeh] = useState<Vehicle>(() => {
    try { return { ...VEHICLES[0], ...JSON.parse(localStorage.getItem(VEH_KEY) ?? "{}") }; } catch { return VEHICLES[0]; }
  });
  const [soc, setSoc] = useState(0.6);
  const [f, setF] = useState({ text: "", state: "", dcOnly: false, fast50: false, compatible: true, openNow: false,
    favOnly: false, workingOnly: false });
  const [trip, setTrip] = useState<TripState>({ dest: null, route: null, plan: null, busy: false, error: "",
    liveConditions: true, cond: null, flatPlan: null });
  const [toast, setToast] = useState<{ text: string; id: string } | null>(null);
  const [alerts, setAlerts] = useState<ChargerAlert[]>([]);
  const [hexRes, setHexRes] = useState(0);
  const [hexes, setHexes] = useState<Hex[]>([]);
  const [session, setSession] = useState<Session | null>(() => { try { return JSON.parse(localStorage.getItem("tarang.session") ?? "null"); } catch { return null; } });
  const watchId = useRef<number | null>(null);
  useEffect(() => { if (!toast) return; const t = setTimeout(() => setToast(null), 8000); return () => clearTimeout(t); }, [toast]);

  // Load stations, then keep community status fresh.
  useEffect(() => {
    get<Payload>("/api/public-chargers").then((d) => {
      setData(d);
      const id = decodeURIComponent(window.location.hash.replace(/^#chargers\/?/, ""));
      if (id) { const s = d.stations.find((x) => x.id === id); if (s) setSelected(s); }
    }).catch(() => {});
    const loadLive = () => get<Record<string, unknown>[]>("/api/public-chargers/live")
      .then((rows) => setLive(new Map(rows.map((r) => { const l = normLive(r); return [l.station_id, l]; })))).catch(() => {});
    loadLive();
    const t = setInterval(loadLive, 60000); // backup; check-ins normally arrive over the stream below
    // Live push: the Flink job's new state for a station reaches every open map in ~150 ms
    // (measured, bench/community.py): check-in → Kafka → Flink → Kafka → API → here.
    const es = new EventSource("/api/stream");
    es.addEventListener("station", (e) => {
      try {
        const l = normLive(JSON.parse((e as MessageEvent).data));
        if (l.station_id.startsWith("bench:")) return;
        setLive((m) => { const n = new Map(m); n.set(l.station_id, l); return n; });
        setToast({ text: `Just now: ${STATUS_LABEL[l.last_status] ?? l.last_status}`, id: l.station_id });
      } catch { /* ignore malformed */ }
    });
    es.addEventListener("charger_alert", (e) => {
      try {
        const a = JSON.parse((e as MessageEvent).data) as ChargerAlert;
        if (a.station_id.startsWith("bench:")) return;
        setAlerts((xs) => [a, ...xs].slice(0, 50));
        setToast({ text: a.type === "PUBLIC_CHARGER_DOWN" ? `Outage: ${a.detail}` : `Back up: ${a.detail}`, id: a.station_id });
      } catch { /* ignore malformed */ }
    });
    return () => { es.close(); clearInterval(t); if (watchId.current != null) navigator.geolocation.clearWatch(watchId.current); };
  }, []);
  useEffect(() => { if (showDeserts && !deserts.length) get<Desert[]>("/api/charging-deserts").then(setDeserts).catch(() => {}); }, [showDeserts, deserts.length]);
  useEffect(() => { localStorage.setItem(FAV_KEY, JSON.stringify([...favs])); }, [favs]);
  useEffect(() => { localStorage.setItem(VEH_KEY, JSON.stringify(veh)); }, [veh]);
  useEffect(() => {
    if (selected) history.replaceState(null, "", `#chargers/${encodeURIComponent(selected.id)}`);
    else history.replaceState(null, "", "#chargers");
  }, [selected]);

  const locate = async () => {
    if (!window.isSecureContext) { setGeoMsg(explainGeoError("insecure")); return; }
    if (!("geolocation" in navigator)) { setGeoMsg(explainGeoError("unsupported")); return; }
    try {
      const p = await navigator.permissions?.query({ name: "geolocation" as PermissionName });
      if (p?.state === "denied") { setGeoMsg(explainGeoError(1)); return; }
    } catch { /* ask anyway */ }
    setGeoMsg("Asking the browser for your location… (allow it if a prompt appears)");
    if (watchId.current != null) navigator.geolocation.clearWatch(watchId.current);
    const got = (g: GeolocationPosition) => { setPos({ lat: g.coords.latitude, lon: g.coords.longitude, accuracy: g.coords.accuracy, source: "gps" }); setGeoMsg(""); };
    navigator.geolocation.getCurrentPosition(got, (e) => setGeoMsg(explainGeoError(e.code)), { enableHighAccuracy: false, maximumAge: 60000, timeout: 15000 });
    watchId.current = navigator.geolocation.watchPosition(got, () => {}, { enableHighAccuracy: true, maximumAge: 15000, timeout: 30000 });
  };
  const setHere = useCallback((lat: number, lon: number) => {
    if (watchId.current != null) { navigator.geolocation.clearWatch(watchId.current); watchId.current = null; }
    setPos({ lat, lon, accuracy: 0, source: "manual" }); setGeoMsg("");
  }, []);
  const onMapPick = useCallback((lat: number, lon: number) => {
    if (pick === "dest") { setTrip((t) => ({ ...t, dest: { lat, lon, name: "Point on map" }, route: null, plan: null })); setPick("here"); }
    else setHere(lat, lon);
  }, [pick, setHere]);

  const all = data?.stations ?? [];
  const states = useMemo(() => [...new Set(all.map((s) => s.state).filter(Boolean))].sort(), [all]);
  const filtered = useMemo(() => all.filter((s) => {
    const c = conns(s);
    if (f.dcOnly && !s.dc) return false;
    if (f.fast50 && !(s.max_power_kw >= 50)) return false;
    if (f.state && s.state !== f.state) return false;
    if (f.compatible && compatibility(c, veh) === "no") return false;
    if (f.openNow && openNow(s.opening_hours) === "closed") return false;
    if (f.favOnly && !favs.has(s.id)) return false;
    if (f.workingOnly) { const l = live.get(s.id); if (!l || l.state === "down" || l.state === "suspect") return false; }
    if (f.text) {
      const t = f.text.toLowerCase();
      if (![s.name, s.operator, s.address, s.state].some((v) => v?.toLowerCase().includes(t))) return false;
    }
    return true;
  }), [all, f, veh, favs, live]);

  const rangeNow = realRangeKm(veh) * soc;
  const nearest = useMemo(() => pos ? filtered.map((s) => ({ s, d: km(pos, s) })).sort((a, b) => a.d - b.d).slice(0, 12) : [], [filtered, pos]);

  const planTrip = async () => {
    if (!pos || !trip.dest) return;
    setTrip((t) => ({ ...t, busy: true, error: "" }));
    const r = await route([pos.lon, pos.lat], [trip.dest.lon, trip.dest.lat]);
    const cands = filtered.filter((s) => compatibility(conns(s), veh) !== "no")
      .map((s) => ({ id: s.id, lon: s.lon, lat: s.lat, dc: !!s.dc, kw: s.max_power_kw, name: s.name }));
    const placed = placeAlong(r, cands, 6);
    const mins = (c: { kw: number; dc: boolean }, from: number, to: number) => estimate(veh, from, to, c.kw, c.dc, "").minutes;
    const flat = plan(r.km, placed, realRangeKm(veh), soc, 0.1, 0.8, mins);
    let cond: Conditions | null = null, p = flat, error = "";
    if (trip.liveConditions) {
      try {
        cond = await conditionsAlong(r, (veh.batteryKwh * 1000) / realRangeKm(veh));
        const c = cond;
        // Plan in "flat, calm equivalent" kilometres; keep the road kilometre for display.
        const eq = placed.map((x) => ({ ...x, roadKm: x.alongKm, alongKm: c.equivKm(x.alongKm) }));
        p = plan(c.equivKm(r.km), eq, realRangeKm(veh), soc, 0.1, 0.8, mins);
      } catch { error = "Live weather and elevation were unavailable; this plan assumes flat roads and calm air."; }
    }
    setTrip((t) => ({ ...t, route: r, plan: p, flatPlan: flat, cond, busy: false, error }));
  };

  const toggleFav = (id: string) => setFavs((s) => { const n = new Set(s); if (n.has(id)) n.delete(id); else n.add(id); return n; });
  const set = (patch: Partial<typeof f>) => setF((x) => ({ ...x, ...patch }));

  return (
    <div className="finder">
      {session && <ChargeTimer session={session} onEnd={() => { setSession(null); localStorage.removeItem("tarang.session"); }} />}
      {toast && <div className="toast" role="status" onClick={() => { const st = all.find((x) => x.id === toast.id); if (st) setSelected(st); setToast(null); }}>
        ● {toast.text} at {all.find((x) => x.id === toast.id)?.name || "a charger"} <span className="muted small">(tap to open)</span></div>}
      <section className="card finder-head">
        <div>
          <h2>Public EV chargers in South India</h2>
          <p className="muted small">
            {all.length} stations from {(data?.sources ?? []).map((s) => s.source).join(" + ") || "…"}
            {data?.sources?.[0]?.last_run ? `, refreshed ${data.sources[0].last_run.slice(0, 16)} IST` : ""}. Live status
            comes from drivers' check-ins (operators do not publish it openly in India).
          </p>
        </div>
        <div className="locate">
          <button className="primary" onClick={locate}>{pos?.source === "gps" ? "Update my location" : "Use my location"}</button>
          <select aria-label="Start from a city" value="" onChange={(e) => { const c = CITIES.find((x) => x.name === e.target.value); if (c) setHere(c.lat, c.lon); }}>
            <option value="">…or start from a city</option>
            {CITIES.map((c) => <option key={c.name}>{c.name}</option>)}
          </select>
          <span className="muted small">{pick === "dest" ? "Click the map to set the destination" : "or click the map to set where you are"}</span>
        </div>
      </section>
      {geoMsg && <div className="card muted small">{geoMsg}</div>}

      <section className="card vehicle">
        <label className="small">Vehicle
          <select value={veh.id} onChange={(e) => setVeh({ ...VEHICLES.find((v) => v.id === e.target.value)! })}>
            {VEHICLES.map((v) => <option key={v.id} value={v.id}>{v.name}</option>)}
          </select>
        </label>
        {veh.id === "custom" && <>
          <label className="small">Battery kWh <input type="number" min={2} max={200} value={veh.batteryKwh} onChange={(e) => setVeh({ ...veh, batteryKwh: +e.target.value })} /></label>
          <label className="small">Claimed range km <input type="number" min={50} max={1000} value={veh.claimedRangeKm} onChange={(e) => setVeh({ ...veh, claimedRangeKm: +e.target.value })} /></label>
          <label className="small">Max DC kW <input type="number" min={0} max={350} value={veh.maxDcKw} onChange={(e) => setVeh({ ...veh, maxDcKw: +e.target.value })} /></label>
        </>}
        <label className="small soc">Battery now <b>{Math.round(soc * 100)}%</b>
          <input type="range" min={5} max={100} value={Math.round(soc * 100)} onChange={(e) => setSoc(+e.target.value / 100)} />
        </label>
        <span className="muted small">≈ {Math.round(rangeNow)} km real-world range now (75% of the claimed {veh.claimedRangeKm} km at 100%)</span>
      </section>

      <section className="card filters">
        <input placeholder="Search name, operator, town" value={f.text} onChange={(e) => set({ text: e.target.value })} />
        <select value={f.state} onChange={(e) => set({ state: e.target.value })} aria-label="State">
          <option value="">All states</option>{states.map((s) => <option key={s}>{s}</option>)}
        </select>
        <label className="small"><input type="checkbox" checked={f.compatible} onChange={(e) => set({ compatible: e.target.checked })} /> fits my car</label>
        <label className="small"><input type="checkbox" checked={f.dcOnly} onChange={(e) => set({ dcOnly: e.target.checked })} /> DC fast</label>
        <label className="small"><input type="checkbox" checked={f.fast50} onChange={(e) => set({ fast50: e.target.checked })} /> 50 kW+</label>
        <label className="small"><input type="checkbox" checked={f.openNow} onChange={(e) => set({ openNow: e.target.checked })} /> open now</label>
        <label className="small"><input type="checkbox" checked={f.workingOnly} onChange={(e) => set({ workingOnly: e.target.checked })} /> reported working</label>
        <label className="small"><input type="checkbox" checked={f.favOnly} onChange={(e) => set({ favOnly: e.target.checked })} /> ★ favourites</label>
        <label className="small"><input type="checkbox" checked={showDeserts} onChange={(e) => setShowDeserts(e.target.checked)} /> charging deserts</label>
        {showDeserts && <span className="small desert-legend" title="0.1° cells (~11 km) with a city, town or village in OpenStreetMap; distance from the cell centre to the nearest public charger in the data">
          km to nearest charger: <i style={{ background: "#f6d860" }} />10 <i style={{ background: "#f09a3e" }} />25 <i style={{ background: "#e0523a" }} />50 <i style={{ background: "#8f1d2c" }} />100+</span>}
        <span className="muted small">{filtered.length} shown</span>
      </section>

      <div className="finder-grid">
        <div className="card map-card">
          <FinderMap stations={filtered} live={live} pos={pos} selected={selected} onSelect={setSelected} dark={dark}
                     onPick={onMapPick} ringKm={pos ? rangeNow * 0.77 : 0} trip={trip} deserts={showDeserts ? deserts : []} hexes={hexRes ? hexes : []} />
          <div className="map-legend">
            <span><i className="dot-dc" />DC fast</span><span><i className="dot-ac" />AC / unknown</span>
            <span><i className="dot-me" />You</span>
            {pos && <span><i className="ring-range" />reachable now</span>}
            {showDeserts && <span><i className="dot-desert" />&gt;50 km to a DC charger</span>}
          </div>
        </div>
        <div className="finder-side">
          {selected && <StationCard s={selected} pos={pos} veh={veh} soc={soc} live={live.get(selected.id)} fav={favs.has(selected.id)}
                                    onFav={() => toggleFav(selected.id)} onClose={() => setSelected(null)}
                                    onStart={setSession} onCheckedIn={() => { /* the new state arrives over the stream */ }} />}
          <div className="card">
            <div className="tabs small-tabs">
              <button className={tab === "near" ? "on" : ""} onClick={() => setTab("near")}>Nearest</button>
              <button className={tab === "trip" ? "on" : ""} onClick={() => setTab("trip")}>Plan a trip</button>
              <button className={tab === "net" ? "on" : ""} onClick={() => setTab("net")}>Network</button>
            </div>
            {tab === "net" ? (
              <NetworkPanel alerts={alerts} setAlerts={setAlerts} hexRes={hexRes} setHexRes={setHexRes} setHexes={setHexes}
                            stations={all} onSelect={setSelected} />
            ) : tab === "near" ? (
              <>
                {!pos && <p className="muted small">Share your location, pick a city, or click the map. Your location stays in this browser.</p>}
                <ul className="nearest">
                  {nearest.map(({ s, d }) => {
                    const l = live.get(s.id);
                    const reach = d * 1.3 <= rangeNow * 0.9;
                    return (
                      <li key={s.id} onClick={() => setSelected(s)} className={selected?.id === s.id ? "sel" : ""}>
                        <div><b>{favs.has(s.id) ? "★ " : ""}{s.name}</b>
                          <div className="muted small">{s.operator || "operator unknown"} · {s.max_power_kw ? `${s.max_power_kw} kW` : s.dc ? "DC" : "AC"}
                            {l && (l.state === "down" || Date.now() - l.last_ms < 6 * 3600e3) && <span className={`pill pill-st-${l.state}`}> {STATE_LABEL[l.state]} · {ago(l.last_ms)}</span>}
                          </div></div>
                        <div className="dist"><b>{d < 1 ? `${Math.round(d * 1000)} m` : `${d.toFixed(1)} km`}</b>
                          <div className={`small ${reach ? "muted" : "warn-text"}`}>{reach ? "in range" : "beyond range"}</div></div>
                      </li>);
                  })}
                  {pos && nearest.length === 0 && <li className="muted">No station matches the filters.</li>}
                </ul>
              </>
            ) : (
              <TripPanel pos={pos} trip={trip} setTrip={setTrip} plan={planTrip} pickDest={() => setPick("dest")}
                         veh={veh} soc={soc} stations={all} onSelect={setSelected} />
            )}
          </div>
        </div>
      </div>
      <p className="muted small">Station data © OpenStreetMap contributors (ODbL){(data?.sources ?? []).some((s) => s.source === "openchargemap") ? ", Open Charge Map contributors (CC BY 4.0)" : ""}.
        Routes from the public OSRM router (OpenStreetMap data); your start and destination are sent to it only when you plan a trip.
        Charge times and costs are estimates. <a href={`https://www.openstreetmap.org/edit#map=16/${pos?.lat ?? 12.97}/${pos?.lon ?? 77.59}`} target="_blank" rel="noreferrer">Add a missing charger to OpenStreetMap</a>.</p>
    </div>
  );
}

// ------------------------------------------------------------------ trip panel

function TripPanel({ pos, trip, setTrip, plan: run, pickDest, veh, soc, stations, onSelect }: {
  pos: Pos | null; trip: TripState;
  setTrip: React.Dispatch<React.SetStateAction<TripState>>;
  plan: () => void; pickDest: () => void; veh: Vehicle; soc: number; stations: Station[]; onSelect: (s: Station) => void;
}) {
  const p = trip.plan, r = trip.route;
  const byId = new Map(stations.map((s) => [s.id, s]));
  const cost = p ? p.stops.reduce((a, s) => a + estimate(veh, s.arriveSoc, s.departSoc, s.kw, s.dc, byId.get(s.id)?.fee ?? "").cost, 0) : 0;
  return (
    <div className="trip">
      <p className="muted small">From: {pos ? (pos.source === "gps" ? "your location" : "the point you chose") : "set a start first (location, city or map)"}</p>
      <div className="locate left">
        <select value="" aria-label="Destination city" onChange={(e) => {
          const c = CITIES.find((x) => x.name === e.target.value);
          if (c) setTrip((t) => ({ ...t, dest: { ...c }, route: null, plan: null }));
        }}>
          <option value="">{trip.dest ? `To: ${trip.dest.name}` : "Destination city…"}</option>
          {CITIES.map((c) => <option key={c.name}>{c.name}</option>)}
        </select>
        <button onClick={pickDest}>Pick on map</button>
        <button className="primary" disabled={!pos || !trip.dest || trip.busy} onClick={run}>{trip.busy ? "Planning…" : "Plan trip"}</button>
      </div>
      <label className="small"><input type="checkbox" checked={trip.liveConditions}
        onChange={(e) => setTrip((t) => ({ ...t, liveConditions: e.target.checked }))} /> use live weather and hills (Open-Meteo)</label>
      {trip.error && <p className="warn-text small">{trip.error}</p>}
      {r && p && (
        <div className="trip-result">
          <p><b>{Math.round(r.km)} km</b>, about <b>{fmtMin(r.minutes + p.chargeMin)}</b> ({fmtMin(r.minutes)} driving{p.stops.length ? ` + ${fmtMin(p.chargeMin)} charging` : ""})
            {r.source === "straight-line" && <span className="warn-text"> · router unavailable, straight-line estimate</span>}</p>
          {trip.cond && <ConditionsNote c={trip.cond} flat={trip.flatPlan} p={p} />}
          {p.ok ? (
            <p className="small">{p.stops.length === 0 ? "No charging needed. " : `${p.stops.length} charging stop${p.stops.length > 1 ? "s" : ""}, about ₹${Math.round(cost)}. `}
              Arrive with about <b>{Math.round(p.arriveSoc * 100)}%</b>. Starting at {Math.round(soc * 100)}%, keeping 10% in reserve,
              charging only what the next leg needs (at most 80% on DC, where charging slows down). Optimised for least total time.</p>
          ) : (
            <p className="warn-text small">No compatible charger within reach after km {Math.round(p.gapFromKm ?? 0)}: a charging desert for this car.
              Start with more charge, or include AC/unknown connectors.</p>
          )}
          <ol className="stops">
            {p.stops.map((s, i) => (
              <li key={s.id} onClick={() => { const st = byId.get(s.id); if (st) onSelect(st); }}>
                <b>{i + 1}. {s.name}</b> <span className="muted small">at km {Math.round(s.roadKm ?? s.alongKm)} · {s.dc ? `${s.kw || "DC"} kW` : "AC"}</span>
                <div className="small muted">arrive {Math.round(s.arriveSoc * 100)}% → charge to {Math.round(s.departSoc * 100)}% · {fmtMin(s.chargeMin)}{s.detourKm > 1 ? ` · ${s.detourKm.toFixed(1)} km off the route` : ""}</div>
              </li>))}
          </ol>
        </div>
      )}
    </div>
  );
}

function ConditionsNote({ c, flat, p }: { c: Conditions; flat: Plan | null; p: Plan }) {
  const pct = Math.round((c.energyFactor - 1) * 100);
  const hw = Math.round(c.avgHeadwindKmh);
  const diff = flat && flat.ok && p.ok ? Math.round(p.chargeMin - flat.chargeMin) : 0;
  const prof = c.samples.map((s) => s.elev);
  const lo = Math.min(...prof), hi = Math.max(...prof);
  const W = 260, H = 44;
  const path = prof.map((e, i) => `${i ? "L" : "M"}${((i / Math.max(1, prof.length - 1)) * W).toFixed(1)},${(H - 2 - ((e - lo) / Math.max(1, hi - lo)) * (H - 6)).toFixed(1)}`).join(" ");
  return (
    <div className="conditions small">
      <div>
        <b>Live conditions:</b> {Math.round(c.avgTemp)}°C, {hw > 1 ? `${hw} km/h headwind` : hw < -1 ? `${-hw} km/h tailwind` : "little wind"},
        {" "}{Math.round(c.climbM)} m up / {Math.round(c.descentM)} m down{c.rainy ? ", rain" : ""}.
        {" "}This trip needs about <b>{pct >= 0 ? `${pct}% more` : `${-pct}% less`}</b> energy than on flat roads in calm air
        {diff ? <>, which {diff > 0 ? "adds" : "saves"} <b>{fmtMin(Math.abs(diff))}</b> of charging</> : null}.
      </div>
      <svg width={W} height={H} viewBox={`0 0 ${W} ${H}`} aria-label={`Elevation from ${Math.round(lo)} to ${Math.round(hi)} metres`}>
        <path d={`${path} L${W},${H} L0,${H} Z`} className="elev-fill" />
        <path d={path} className="elev-line" />
        <text x="2" y="10" className="elev-label">{Math.round(hi)} m</text>
        <text x="2" y={H - 3} className="elev-label">{Math.round(lo)} m</text>
      </svg>
    </div>
  );
}

// ------------------------------------------------------------------ network panel

type Quality = { state: string; stations: number; pct_power: number; pct_connectors: number; pct_operator: number;
  pct_hours: number; pct_fee: number; known_dc: number };
type PipelineHealth = { health: Record<string, unknown>; rejected_by_reason: { reason: string; n: number }[] };
type History = { changes: { at_ms: number; change: string; n: number }[]; sizes: { at_ms: number; stations: number; dc_stations: number }[] };

function NetworkPanel({ alerts, setAlerts, hexRes, setHexRes, setHexes, stations, onSelect }: {
  alerts: ChargerAlert[]; setAlerts: (a: ChargerAlert[]) => void; hexRes: number; setHexRes: (r: number) => void;
  setHexes: (h: Hex[]) => void; stations: Station[]; onSelect: (s: Station) => void;
}) {
  const [health, setHealth] = useState<PipelineHealth | null>(null);
  const [hist, setHist] = useState<History | null>(null);
  const [quality, setQuality] = useState<Quality[]>([]);
  useEffect(() => {
    const load = () => {
      get<PipelineHealth>("/api/community/pipeline").then(setHealth).catch(() => {});
      get<ChargerAlert[]>("/api/public-chargers/alerts").then((a) => setAlerts(a.map((x) => ({ ...x, start_ms: num(x.start_ms), detected_ms: num(x.detected_ms), value: num(x.value) })))).catch(() => {});
    };
    load();
    get<History>("/api/public-chargers/history").then(setHist).catch(() => {});
    get<Quality[]>("/api/public-chargers/quality").then(setQuality).catch(() => {});
    const t = setInterval(load, 15000);
    return () => clearInterval(t);
  }, [setAlerts]);
  useEffect(() => {
    if (!hexRes) { setHexes([]); return; }
    get<Hex[]>(`/api/public-chargers/h3?res=${hexRes}`).then((h) => setHexes(h.map((x) => ({ ...x, stations: num(x.stations), dc: num(x.dc) })))).catch(() => {});
  }, [hexRes, setHexes]);
  const byId = new Map(stations.map((s) => [s.id, s]));
  const h = health?.health ?? {};
  const sizes = hist?.sizes ?? [];
  const W = 280, H = 70;
  const maxN = Math.max(1, ...sizes.map((x) => num(x.stations)));
  const t0 = sizes.length ? num(sizes[0].at_ms) : 0, t1 = sizes.length ? num(sizes[sizes.length - 1].at_ms) : 1;
  const xy = (x: { at_ms: number; stations: number }) =>
    `${(((num(x.at_ms) - t0) / Math.max(1, t1 - t0)) * (W - 10) + 5).toFixed(1)},${(H - 5 - (num(x.stations) / maxN) * (H - 15)).toFixed(1)}`;
  const totals = (hist?.changes ?? []).reduce<Record<string, number>>((a, c) => { a[c.change] = (a[c.change] ?? 0) + num(c.n); return a; }, {});
  return (
    <div className="network small">
      <h3>Check-in pipeline (live)</h3>
      <p className="muted">Kafka → Flink (trust filter, per-station health) → Kafka → ClickHouse and this map. Latency is
        measured from the API's acceptance to Flink's result reaching Kafka.</p>
      <dl className="health">
        <dt>Check-ins, 24 h</dt><dd>{String(h.checkins_24h ?? "–")}</dd>
        <dt>Rejected by trust filter</dt><dd>{String(h.rejected_24h ?? "–")}{(health?.rejected_by_reason ?? []).length ? ` (${health!.rejected_by_reason.map((r) => `${r.reason} ${r.n}`).join(", ")})` : ""}</dd>
        <dt>Stations with reports</dt><dd>{String(h.stations_with_reports ?? "–")}</dd>
        <dt>Down right now</dt><dd>{String(h.down_now ?? "–")}</dd>
        <dt>End-to-end p50 / p99</dt><dd>{h.e2e_p50_ms != null && !Number.isNaN(num(h.e2e_p50_ms)) ? `${Math.round(num(h.e2e_p50_ms))} / ${Math.round(num(h.e2e_p99_ms))} ms` : "no check-ins in 24 h"}</dd>
      </dl>

      <h3>Outages reported by drivers</h3>
      {alerts.length === 0 ? <p className="muted">None so far. Two or more drivers reporting a charger broken within an hour opens an outage; the next working report closes it.</p> : (
        <ul className="alerts">
          {alerts.slice(0, 12).map((a) => (
            <li key={a.type + a.station_id + a.start_ms} onClick={() => { const s = byId.get(a.station_id); if (s) onSelect(s); }}>
              <span className={`pill ${a.type === "PUBLIC_CHARGER_DOWN" ? "pill-st-down" : "pill-st-ok"}`}>{a.type === "PUBLIC_CHARGER_DOWN" ? "Down" : "Recovered"}</span>{" "}
              <b>{byId.get(a.station_id)?.name || a.station_id}</b> <span className="muted">{ago(a.detected_ms)} · {a.detail}</span>
            </li>))}
        </ul>)}

      <h3>Coverage by H3 hexagon</h3>
      <div className="locate left">
        {[0, 4, 5, 6].map((r) => (
          <button key={r} className={hexRes === r ? "primary" : ""} onClick={() => setHexRes(r)}>
            {r === 0 ? "Off" : `res ${r} (${r === 4 ? "~1,770" : r === 5 ? "~250" : "~36"} km²)`}</button>))}
      </div>
      <p className="muted">Stations per cell, computed in ClickHouse with geoToH3; orange cells have a DC fast charger.</p>

      <h3>Data quality (OpenStreetMap tags)</h3>
      <p className="muted">Share of stations that record each detail. Missing power tags mean "DC fast" is unknown, not absent;
        add details at openstreetmap.org and they appear here after the next daily refresh.</p>
      <table>
        <thead><tr><th>State</th><th>Stations</th><th>Power</th><th>Connectors</th><th>Operator</th><th>Hours</th><th>Known DC</th></tr></thead>
        <tbody>
          {quality.map((q) => (
            <tr key={q.state} className={q.state === "All South India" ? "total" : ""}>
              <td>{q.state}</td><td>{num(q.stations)}</td><td>{num(q.pct_power)}%</td><td>{num(q.pct_connectors)}%</td>
              <td>{num(q.pct_operator)}%</td><td>{num(q.pct_hours)}%</td><td>{num(q.known_dc)}</td>
            </tr>))}
        </tbody>
      </table>

      <h3>Network history (SCD type 2)</h3>
      {sizes.length < 2 ? (
        <p className="muted">History starts with the first refresh after this feature ({sizes.length ? `${num(sizes[0].stations)} stations recorded` : "none yet"}); each daily refresh records added, changed and removed stations.</p>
      ) : (
        <svg width={W} height={H} viewBox={`0 0 ${W} ${H}`} aria-label="Stations over time">
          <polyline points={sizes.map(xy).join(" ")} className="elev-line" />
        </svg>)}
      {Object.keys(totals).length > 0 && <p className="muted">Recorded changes: {Object.entries(totals).map(([k, v]) => `${v} ${k}`).join(", ")}.</p>}
    </div>
  );
}

// ------------------------------------------------------------------ station card

function StationCard({ s, pos, veh, soc, live, fav, onFav, onClose, onCheckedIn, onStart }: {
  s: Station; pos: Pos | null; veh: Vehicle; soc: number; live?: Live; fav: boolean; onFav: () => void; onClose: () => void; onCheckedIn: () => void;
  onStart: (x: Session) => void;
}) {
  const c = conns(s);
  const d = pos ? km(pos, s) : null;
  const [detail, setDetail] = useState<Detail | null>(null);
  const [form, setForm] = useState({ status: "working", wait: 0, comment: "" });
  const [msg, setMsg] = useState("");
  const compat = compatibility(c, veh);
  const est = estimate(veh, soc, 0.8, s.max_power_kw, !!s.dc, s.fee);
  const open = openNow(s.opening_hours);
  const load = useCallback(() => get<Detail>(`/api/public-chargers/detail?id=${encodeURIComponent(s.id)}`).then(setDetail).catch(() => {}), [s.id]);
  useEffect(() => { setDetail(null); setMsg(""); load(); }, [load]);

  const checkin = async () => {
    const r = await fetch("/api/public-chargers/checkin", { method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ station_id: s.id, status: form.status, wait_min: form.wait, comment: form.comment }) });
    setMsg(r.ok ? "Thanks, your check-in is live for every driver." : r.status === 429 ? "You checked in here a moment ago." : "Could not save the check-in.");
    if (r.ok) { setForm({ status: "working", wait: 0, comment: "" }); load(); onCheckedIn(); }
  };
  const share = async () => {
    const url = `${location.origin}/#chargers/${encodeURIComponent(s.id)}`;
    try { await navigator.clipboard.writeText(url); setMsg("Link copied."); } catch { setMsg(url); }
  };
  const nearbyBy = (detail?.nearby ?? []).reduce<Record<string, { name: string; distance_m: number }[]>>((a, n) => {
    (a[n.category] ??= []).push(n); return a; }, {});

  return (
    <div className="card station">
      <div className="card-head"><h2>{fav ? "★ " : ""}{s.name}</h2><button onClick={onClose} aria-label="Close">×</button></div>
      <p className="muted small">{s.operator || "Operator unknown"}{s.address ? ` · ${s.address}` : ""} · {s.state}{d != null ? ` · ${d.toFixed(1)} km away` : ""}</p>
      <div className="badges">
        {live && live.state === "down"
          ? <span className="pill pill-st-down">Down since {ago(live.down_since_ms)} · {live.distinct_reporters > 1 ? "several drivers reported it" : "reported"}</span>
          : live && Date.now() - live.last_ms < 24 * 3600e3
            ? <span className={`pill pill-st-${live.state}`}>{STATE_LABEL[live.state]} · last report {ago(live.last_ms)}{live.last_wait_min ? ` · waited ${live.last_wait_min} min` : ""}</span>
            : <span className="pill">No check-in in the last 24 h</span>}
        {live && live.expected_wait_min >= 1 && Date.now() - live.last_ms < 3 * 3600e3 &&
          <span className="pill pill-st-busy" title="Decaying average of reported waits (half-life 45 min)">Expected wait ~{Math.round(live.expected_wait_min * Math.pow(2, -(Date.now() - live.last_ms) / 2.7e6))} min</span>}
        {live && <span className="pill" title="Time-decayed (14-day half-life) share of working reports, with two imaginary reports each way">
          Reliability {live.reliability}% ({live.evidence.toFixed(1)} weighted reports, {live.distinct_reporters} drivers)</span>}
        <span className={`pill ${compat === "yes" ? "pill-working" : compat === "no" ? "pill-broken" : ""}`}>
          {compat === "yes" ? `Fits your ${veh.name.split(" ").slice(0, 2).join(" ")}` : compat === "no" ? "Connector does not fit your car" : "Connector not recorded"}</span>
        <span className="pill">{open === "open" ? "Open now" : open === "closed" ? "Closed now" : "Hours unknown"}</span>
      </div>
      <div className="nav-buttons">
        <a className="primary" href={googleDirections(s, pos)} target="_blank" rel="noreferrer">Navigate</a>
        <a href={`https://www.openstreetmap.org/directions?engine=fossgis_osrm_car&route=${encodeURIComponent(pos ? `${pos.lat},${pos.lon};${s.lat},${s.lon}` : `;${s.lat},${s.lon}`)}`} target="_blank" rel="noreferrer">OSM route</a>
        <button onClick={onFav}>{fav ? "★ Saved" : "☆ Save"}</button>
        <button onClick={share}>Share link</button>
        <button onClick={() => onStart(startSession({ stationId: s.id, name: s.name, startMs: Date.now(), fromSoc: soc, toSoc: 0.8,
          minutes: est.minutes, kwh: est.kwh, cost: est.cost }))} disabled={soc >= 0.8}>⚡ Start charging timer</button>
      </div>
      <p className="small"><b>{Math.round(soc * 100)}% → 80%</b>: about <b>{fmtMin(est.minutes)}</b> at ~{Math.round(est.kw)} kW,
        {" "}{est.kwh.toFixed(1)} kWh, about <b>₹{Math.round(est.cost)}</b>{est.tariffStated ? " at the station's stated tariff" : ` at a typical ₹${est.dc ? 21 : 13}/kWh (check the operator's app)`}.</p>
      <table>
        <thead><tr><th>Connector</th><th>Power</th><th>Count</th></tr></thead>
        <tbody>
          {c.map((x, i) => <tr key={i}><td>{x.type}</td><td>{x.power_kw ? `${x.power_kw} kW` : "–"}</td><td>{x.count || "–"}</td></tr>)}
          {c.length === 0 && <tr><td colSpan={3} className="muted">Connector types not recorded.</td></tr>}
        </tbody>
      </table>
      <dl className="health">
        <dt>Charging points</dt><dd>{s.points || "–"}</dd>
        <dt>Hours</dt><dd>{s.opening_hours || "–"}</dd>
        <dt>Fee</dt><dd>{s.fee || "–"}</dd>
        <dt>Payment</dt><dd>{s.payment || "–"}</dd>
        {s.phone && <><dt>Phone</dt><dd><a href={`tel:${s.phone}`}>{s.phone}</a></dd></>}
        {s.website && <><dt>Website</dt><dd><a href={s.website} target="_blank" rel="noreferrer">open</a></dd></>}
        <dt>Source</dt><dd>{s.matched_id
          ? <><a href={osmLink(s.id)} target="_blank" rel="noreferrer">OpenStreetMap</a>{" + "}
              <a href={ocmLink(s.matched_id)} target="_blank" rel="noreferrer" title="Same site in both sources; details OpenStreetMap lacked were filled from Open Charge Map">Open Charge Map</a></>
          : osmLink(s.id) ? <a href={osmLink(s.id)} target="_blank" rel="noreferrer">{s.source}</a> : s.source}{s.last_verified ? `, verified ${s.last_verified}` : ""}</dd>
      </dl>

      {Object.keys(nearbyBy).length > 0 && <>
        <h3>While you charge (within 300 m)</h3>
        <p className="muted small">Places mapped as points in OpenStreetMap; a shop mapped only as a building outline is missed.</p>
        <ul className="nearby">
          {Object.entries(nearbyBy).map(([cat, items]) => (
            <li key={cat}><b>{cat}</b> <span className="muted small">{items.slice(0, 3).map((n) => `${n.name || "unnamed"} (${n.distance_m} m)`).join(" · ")}</span></li>))}
        </ul>
      </>}

      <h3>Check in</h3>
      <div className="checkin">
        <select value={form.status} onChange={(e) => setForm({ ...form, status: e.target.value })}>
          <option value="working">Charged fine</option><option value="waiting">Had to wait</option>
          <option value="busy">All plugs busy</option><option value="broken">Not working</option>
        </select>
        {(form.status === "waiting" || form.status === "busy") && <input type="number" min={0} max={600} value={form.wait} onChange={(e) => setForm({ ...form, wait: +e.target.value })} aria-label="Minutes waited" title="Minutes waited" />}
        <input placeholder="Comment (optional)" maxLength={280} value={form.comment} onChange={(e) => setForm({ ...form, comment: e.target.value })} />
        <button className="primary" onClick={checkin}>Post</button>
      </div>
      {msg && <p className="small muted">{msg}</p>}
      {(detail?.checkins ?? []).length > 0 && <ul className="checkins">
        {detail!.checkins.map((k, i) => <li key={i}><span className={`pill pill-${k.status}`}>{STATUS_LABEL[k.status]}</span>
          <span className="muted small"> {ago(k.at_ms)}{k.wait_min ? ` · waited ${k.wait_min} min` : ""}</span>{k.comment && <div className="small">{k.comment}</div>}</li>)}
      </ul>}
    </div>
  );
}

// ------------------------------------------------------------------ map

function FinderMap({ stations, live, pos, selected, onSelect, dark, onPick, ringKm, trip, deserts, hexes }: {
  stations: Station[]; live: Map<string, Live>; pos: Pos | null; selected: Station | null; onSelect: (s: Station) => void;
  dark: boolean; onPick: (lat: number, lon: number) => void; ringKm: number;
  trip: { route: Route | null; plan: Plan | null; dest: { lat: number; lon: number } | null }; deserts: Desert[]; hexes: Hex[];
}) {
  const box = useRef<HTMLDivElement>(null);
  const map = useRef<maplibregl.Map | null>(null);
  const ready = useRef(false);
  const byId = useRef(new Map<string, Station>());
  const flewTo = useRef(false);
  const latest = useRef({ stations, live, pos, selected, onPick, ringKm, trip, deserts, hexes });
  latest.current = { stations, live, pos, selected, onPick, ringKm, trip, deserts, hexes };

  const fc = (features: GeoJSON.Feature[]): GeoJSON.FeatureCollection => ({ type: "FeatureCollection", features });
  const pt = (lon: number, lat: number, props: Record<string, unknown> = {}): GeoJSON.Feature =>
    ({ type: "Feature", geometry: { type: "Point", coordinates: [lon, lat] }, properties: props });

  const push = useCallback(() => {
    const m = map.current;
    if (!m || !ready.current) return;
    const L = latest.current;
    byId.current = new Map(L.stations.map((s) => [s.id, s]));
    const src = (id: string) => m.getSource(id) as maplibregl.GeoJSONSource;
    src("st").setData(fc(L.stations.map((s) => {
      const l = L.live.get(s.id);
      const fresh = l && (l.state === "down" || Date.now() - l.last_ms < 6 * 3600e3) ? l.state : "";
      return pt(s.lon, s.lat, { id: s.id, dc: s.dc, live: fresh });
    })));
    src("me").setData(fc(L.pos ? [pt(L.pos.lon, L.pos.lat)] : []));
    src("sel").setData(fc(L.selected ? [pt(L.selected.lon, L.selected.lat)] : []));
    src("ring").setData(fc(L.pos && L.ringKm > 0 ? [{ type: "Feature", properties: {},
      geometry: { type: "Polygon", coordinates: [circle([L.pos.lon, L.pos.lat], L.ringKm)] } }] : []));
    src("route").setData(fc(L.trip.route ? [{ type: "Feature", properties: {}, geometry: { type: "LineString", coordinates: L.trip.route.coords } }] : []));
    src("stops").setData(fc([
      ...(L.trip.plan?.stops ?? []).map((s, i) => pt(s.lon, s.lat, { n: String(i + 1) })),
      ...(L.trip.dest ? [pt(L.trip.dest.lon, L.trip.dest.lat, { n: "🏁" })] : []),
    ]));
    // Each desert row is the centre of a 0.1° cell with people in it; draw the cell itself.
    // Distance to any charger: "DC fast" is unknown for most OpenStreetMap stations in India (no
    // power tags), so distance to a known DC charger would mostly measure missing tags.
    src("desert").setData(fc(L.deserts.filter((d) => d.km_to_any > 10).map((d) => ({ type: "Feature", properties: { km: Number(d.km_to_any) },
      geometry: { type: "Polygon", coordinates: [[[d.lon - 0.05, d.lat - 0.05], [d.lon + 0.05, d.lat - 0.05], [d.lon + 0.05, d.lat + 0.05],
        [d.lon - 0.05, d.lat + 0.05], [d.lon - 0.05, d.lat - 0.05]]] } }))));
    src("hex").setData(fc(L.hexes.map((h) => ({ type: "Feature", properties: { n: h.stations, dc: h.dc },
      geometry: { type: "Polygon", coordinates: [[...h.boundary, h.boundary[0]]] } }))));
  }, []);

  useEffect(() => {
    if (!box.current) return;
    const m = new maplibregl.Map({ container: box.current, style: dark ? STYLE_DARK : STYLE_LIGHT, center: [78.6, 12.5], zoom: 5.4, attributionControl: { compact: true } });
    map.current = m;
    m.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-right");
    m.on("load", () => {
      const empty = fc([]);
      for (const id of ["me", "sel", "ring", "route", "stops", "desert", "hex"]) m.addSource(id, { type: "geojson", data: empty });
      m.addLayer({ id: "hex-fill", type: "fill", source: "hex",
        paint: { "fill-color": ["case", [">", ["get", "dc"], 0], "#eb6834", "#2a78d6"],
          "fill-opacity": ["interpolate", ["linear"], ["get", "n"], 1, 0.15, 10, 0.4, 50, 0.65] } });
      m.addLayer({ id: "hex-line", type: "line", source: "hex", paint: { "line-color": dark ? "#f0efec" : "#333", "line-opacity": 0.25, "line-width": 0.5 } });
      m.addSource("st", { type: "geojson", data: empty, cluster: true, clusterRadius: 40, clusterMaxZoom: 11 });
      m.addLayer({ id: "desert", type: "fill", source: "desert",
        paint: { "fill-color": ["interpolate", ["linear"], ["get", "km"], 10, "#f6d860", 25, "#f09a3e", 50, "#e0523a", 100, "#8f1d2c"],
          "fill-opacity": ["interpolate", ["linear"], ["get", "km"], 10, 0.15, 50, 0.45, 100, 0.6] } });
      m.addLayer({ id: "ring-fill", type: "fill", source: "ring", paint: { "fill-color": "#1baf7a", "fill-opacity": 0.06 } });
      m.addLayer({ id: "ring-line", type: "line", source: "ring", paint: { "line-color": "#1baf7a", "line-width": 2, "line-dasharray": [2, 2] } });
      m.addLayer({ id: "route", type: "line", source: "route", layout: { "line-cap": "round", "line-join": "round" },
        paint: { "line-color": dark ? "#9085e9" : "#6250d6", "line-width": 5, "line-opacity": 0.85 } });
      m.addLayer({ id: "clusters", type: "circle", source: "st", filter: ["has", "point_count"],
        paint: { "circle-color": dark ? "#3987e5" : "#2a78d6", "circle-opacity": 0.75, "circle-radius": ["step", ["get", "point_count"], 14, 20, 18, 100, 24],
          "circle-stroke-width": 2, "circle-stroke-color": dark ? "#1a1a19" : "#fcfcfb" } });
      m.addLayer({ id: "cluster-count", type: "symbol", source: "st", filter: ["has", "point_count"],
        layout: { "text-field": ["get", "point_count_abbreviated"], "text-size": 12 }, paint: { "text-color": "#ffffff" } });
      m.addLayer({ id: "points", type: "circle", source: "st", filter: ["!", ["has", "point_count"]],
        paint: { "circle-radius": 6, "circle-color": ["case", ["==", ["get", "dc"], 1], dark ? "#d95926" : "#eb6834", dark ? "#3987e5" : "#2a78d6"],
          "circle-stroke-width": ["case", ["!=", ["get", "live"], ""], 3, 2],
          "circle-stroke-color": ["match", ["get", "live"], "ok", "#0ca30c", "down", "#d03b3b", "suspect", "#ec835a", "busy", "#fab219", dark ? "#1a1a19" : "#fcfcfb"] } });
      m.addLayer({ id: "sel", type: "circle", source: "sel", paint: { "circle-radius": 12, "circle-color": "rgba(0,0,0,0)", "circle-stroke-width": 3, "circle-stroke-color": dark ? "#f0efec" : "#0b0b0b" } });
      m.addLayer({ id: "stops", type: "circle", source: "stops", paint: { "circle-radius": 11, "circle-color": dark ? "#9085e9" : "#6250d6", "circle-stroke-width": 2, "circle-stroke-color": "#fff" } });
      m.addLayer({ id: "stops-n", type: "symbol", source: "stops", layout: { "text-field": ["get", "n"], "text-size": 12 }, paint: { "text-color": "#fff" } });
      m.addLayer({ id: "me", type: "circle", source: "me", paint: { "circle-radius": 8, "circle-color": "#1baf7a", "circle-stroke-width": 3, "circle-stroke-color": "#ffffff" } });
      m.on("click", (e) => {
        if (m.queryRenderedFeatures(e.point, { layers: ["points", "clusters"] }).length === 0) latest.current.onPick(e.lngLat.lat, e.lngLat.lng);
      });
      m.on("click", "clusters", async (e) => {
        const f = e.features?.[0]; if (!f) return;
        const z = await (m.getSource("st") as maplibregl.GeoJSONSource).getClusterExpansionZoom(f.properties?.cluster_id);
        m.easeTo({ center: (f.geometry as GeoJSON.Point).coordinates as [number, number], zoom: z });
      });
      m.on("click", "points", (e) => { const s = byId.current.get(String(e.features?.[0]?.properties?.id)); if (s) onSelect(s); });
      for (const l of ["clusters", "points"]) {
        m.on("mouseenter", l, () => { m.getCanvas().style.cursor = "pointer"; });
        m.on("mouseleave", l, () => { m.getCanvas().style.cursor = ""; });
      }
      ready.current = true;
      push();
    });
    return () => { ready.current = false; m.remove(); };
  }, [dark]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(push, [stations, live, pos, selected, ringKm, trip, deserts, hexes, push]);
  useEffect(() => {
    const m = map.current; if (!m || !pos) return;
    if (!flewTo.current || pos.source === "manual") { m.flyTo({ center: [pos.lon, pos.lat], zoom: Math.max(m.getZoom(), 10) }); flewTo.current = true; }
  }, [pos]);
  useEffect(() => { const m = map.current; if (m && selected) m.easeTo({ center: [selected.lon, selected.lat], zoom: Math.max(m.getZoom(), 13) }); }, [selected]);
  useEffect(() => {
    const m = map.current; const r = trip.route; if (!m || !r || r.coords.length < 2) return;
    const b = new maplibregl.LngLatBounds(r.coords[0], r.coords[0]);
    for (const c of r.coords) b.extend(c);
    m.fitBounds(b, { padding: 60 });
  }, [trip.route]);

  return <div ref={box} className="map finder-map" aria-label="Map of public EV chargers" />;
}
