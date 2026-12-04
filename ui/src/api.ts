// Typed access to tarang-api.

export type Point = { ts: number; [k: string]: number };

export type Substation = {
  id: string; name: string; city: string; lat: number; lon: number; kv: number;
  import_kw: number | null; export_kw: number | null; solar_kw: number | null; load_kw: number | null;
  readings: number | null; voltage_pu: number | null; freq: number | null;
  events_30m: number | null; critical: number | null;
};

export type GridEvent = {
  event_id: string; type: string; severity: string; entity_type: string; entity_id: string;
  substation_id: string; substation_name: string; city: string; lat: number; lon: number;
  start_ms: number; trigger_ms: number; detected_ms: number; value: number; detail: string;
  acked?: number | boolean;
};

export type TransformerRow = {
  id: string; substation_id: string; kva: number; loading_pct: number; ev_kw: number;
  min_v: number; max_v: number; chargers: number; cap_kw: number;
};

export type Charging = {
  active: { transformer_id: string; substation_id: string; limit_kw: number; loading_pct: number; chargers: number; since_ms: number; reason: string }[];
  last_hour: { engaged: number; released: number; transformers: number };
};

export type Gateways = {
  worst: { gateway: string; transformer_id: string; substation_id: string; meters: number; read_success_pct: number }[];
  overall: { read_success_pct: number };
};

export type Outages = {
  customers_affected: number;
  outages: { substation_id: string; name: string; since_ms: number; customers: number }[];
};

export type Forecast = { points: { ts: number; forecast_mw: number }[]; mape_15m_pct: number | null; method?: string };

export type Overview = {
  series: Point[];
  frequency: Point[];
  counts: { substations: number; meters: number; inverters: number; chargers: number; events_1h: number };
};

export type SubstationDetail = {
  info: { id: string; name: string; city: string; nominal_kv: number };
  series: Point[];
  pmu: Point[];
  transformers: { id: string; kva: number; load_kw: number; solar_kw: number; ev_kw: number; readings: number; revision: number;
                  loading_pct: number; min_v: number; max_v: number }[];
};

export type Pipeline = {
  health: {
    minute_lag_ms: number; pmu_lag_ms: number; grid_alert_p50_ms: number; grid_alert_p99_ms: number;
    corrected_minutes_3h: number; too_late_1d: number; dead_letters_1d: number; faults_injected_1h: number;
  };
  events_by_type: { type: string; n: number }[];
  checkpoint?: { available: boolean; job_state?: string; completed?: number; failed?: number; last_age_s?: number; last_duration_ms?: number };
};

export type EvRow = { site_type: string; sessions: number; energy_kwh: number; avg_kwh: number; avg_minutes: number; peak_kw: number };

export async function get<T>(path: string): Promise<T> {
  const r = await fetch(path);
  if (!r.ok) throw new Error(`${path}: ${r.status}`);
  return r.json() as Promise<T>;
}

/** Converts the Flink event (snake_case JSON from Kafka) to the API shape. */
export function fromStream(e: Record<string, unknown>): GridEvent {
  return {
    event_id: String(e.event_id), type: String(e.type), severity: String(e.severity),
    entity_type: String(e.entity_type), entity_id: String(e.entity_id), substation_id: String(e.substation_id ?? ""),
    substation_name: String(e.substation_name ?? ""), city: String(e.city ?? ""),
    lat: Number(e.lat), lon: Number(e.lon), start_ms: Number(e.start_ms), trigger_ms: Number(e.trigger_ms),
    detected_ms: Number(e.detected_ms), value: Number(e.value), detail: String(e.detail ?? ""),
  };
}

export const EVENT_LABEL: Record<string, string> = {
  UNDER_FREQUENCY: "Under-frequency",
  OVER_FREQUENCY: "Over-frequency",
  VOLTAGE_SAG: "Voltage sag",
  SUBSTATION_OUTAGE: "Substation outage",
  TAMPER_COVER: "Meter cover opened",
  TAMPER_REVERSE_FLOW: "Reverse flow (no net metering)",
  SUSPECTED_BYPASS: "Suspected meter bypass",
  CHARGER_FAULT: "Charger fault",
  CHARGER_STUCK: "Charger stuck at 0 kW",
  HANDSHAKE_FAILURES: "Repeated failed plug-ins",
  DT_OVERLOAD: "Transformer overload",
  DT_UNDERVOLTAGE: "Low voltage on transformer",
  DT_OVERVOLTAGE: "High voltage on transformer",
  DT_REVERSE_POWER: "Reverse power flow (solar)",
  INVERTER_UNDERPERFORMING: "Inverter underperforming",
};

export async function ack(eventId: string): Promise<boolean> {
  const r = await fetch(`/api/events/${eventId}/ack`, { method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ by: "control-room" }) });
  return r.ok;
}
