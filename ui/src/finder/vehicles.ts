// Electric vehicles sold in India, with the figures their makers and Autocar India list.
// "Claimed" range is the certified (MIDC/ARAI) figure; planning uses 75% of it, a common
// real-world allowance for mixed Indian driving with air conditioning.

export type Vehicle = {
  id: string;
  name: string;
  batteryKwh: number;
  claimedRangeKm: number;
  maxDcKw: number;       // 0 = no DC fast charging
  maxAcKw: number;
  connectors: string[];  // connector families the vehicle can use
  twoWheeler?: boolean;
  source: string;
};

export const VEHICLES: Vehicle[] = [
  { id: "nexon-45", name: "Tata Nexon EV 45 kWh", batteryKwh: 45, claimedRangeKm: 489, maxDcKw: 60, maxAcKw: 7.2,
    connectors: ["ccs2", "type2"], source: "Autocar India" },
  { id: "nexon-30", name: "Tata Nexon EV 30 kWh", batteryKwh: 30, claimedRangeKm: 275, maxDcKw: 30, maxAcKw: 7.2,
    connectors: ["ccs2", "type2"], source: "Autocar India" },
  { id: "punch-40", name: "Tata Punch EV 40 kWh", batteryKwh: 40, claimedRangeKm: 468, maxDcKw: 65, maxAcKw: 7.2,
    connectors: ["ccs2", "type2"], source: "Tata Motors / Autocar India" },
  { id: "windsor-53", name: "MG Windsor 52.9 kWh", batteryKwh: 52.9, claimedRangeKm: 449, maxDcKw: 60, maxAcKw: 7.4,
    connectors: ["ccs2", "type2"], source: "Autocar India" },
  { id: "creta-51", name: "Hyundai Creta Electric 51.4 kWh", batteryKwh: 51.4, claimedRangeKm: 473, maxDcKw: 50, maxAcKw: 11,
    connectors: ["ccs2", "type2"], source: "Hyundai India brochure (ARAI 473 km; 10–80% in 58 min on 50 kW)" },
  { id: "creta-42", name: "Hyundai Creta Electric 42 kWh", batteryKwh: 42, claimedRangeKm: 390, maxDcKw: 50, maxAcKw: 11,
    connectors: ["ccs2", "type2"], source: "Hyundai India / Autocar Pro" },
  { id: "be6-79", name: "Mahindra BE 6 79 kWh", batteryKwh: 79, claimedRangeKm: 683, maxDcKw: 175, maxAcKw: 11,
    connectors: ["ccs2", "type2"], source: "Mahindra BE 6 brochure (MIDC P1+P2 683 km; 175 kW DC)" },
  { id: "be6-59", name: "Mahindra BE 6 59 kWh", batteryKwh: 59, claimedRangeKm: 557, maxDcKw: 140, maxAcKw: 11,
    connectors: ["ccs2", "type2"], source: "Mahindra BE 6 brochure (557 km; 140 kW DC)" },
  { id: "curvv-55", name: "Tata Curvv EV 55 kWh", batteryKwh: 55, claimedRangeKm: 502, maxDcKw: 70, maxAcKw: 7.2,
    connectors: ["ccs2", "type2"], source: "Tata Motors specifications page (ARAI 502 km; 70 kW DC). Some outlets quote 585 km" },
  { id: "custom", name: "My EV (custom)", batteryKwh: 40, claimedRangeKm: 400, maxDcKw: 50, maxAcKw: 7.2,
    connectors: ["ccs2", "type2"], source: "your numbers" },
];

export const REAL_WORLD_FACTOR = 0.75;

export const realRangeKm = (v: Vehicle) => v.claimedRangeKm * REAL_WORLD_FACTOR;

/** Which connector family a station's connector name belongs to (OSM and Open Charge Map names). */
export function family(connector: string): string {
  const c = connector.toLowerCase();
  if (c.includes("ccs") || c.includes("combo")) return "ccs2";
  if (c.includes("chademo")) return "chademo";
  if (c.includes("gb/t") || c.includes("gbt") || c.includes("bharat dc") || c.includes("dc-001")) return "gbt";
  if (c.includes("bharat ac") || c.includes("ac-001") || c.includes("3-pin") || c.includes("domestic") || c.includes("industrial")) return "bharat-ac";
  if (c.includes("type 2") || c.includes("type2") || c.includes("mennekes")) return "type2";
  if (c.includes("lec") || c.includes("ather")) return "ather";
  return "other";
}

export type Compat = "yes" | "no" | "unknown";

export function compatibility(stationConnectors: { type: string }[], v: Vehicle): Compat {
  if (stationConnectors.length === 0) return "unknown";
  return stationConnectors.some((c) => v.connectors.includes(family(c.type))) ? "yes" : "no";
}

/** Typical public tariffs in India (₹/kWh incl. GST), used when a station does not state its fee. */
export const TYPICAL_TARIFF = { dc: 21, ac: 13 };

function tariffFrom(fee: string, dc: boolean): { rate: number; stated: boolean } {
  const m = fee?.match(/(\d+(?:\.\d+)?)\s*(?:₹|rs\.?|inr)?\s*\/?\s*(?:per\s*)?kwh/i) ?? fee?.match(/₹\s*(\d+(?:\.\d+)?)/);
  if (m) return { rate: parseFloat(m[1]), stated: true };
  return { rate: dc ? TYPICAL_TARIFF.dc : TYPICAL_TARIFF.ac, stated: false };
}

export type Estimate = { minutes: number; kwh: number; cost: number; kw: number; dc: boolean; tariffStated: boolean };

/**
 * Time and cost to charge from `soc` to `target` at a station. DC charging slows as the battery
 * fills, so the average power is taken as 75% of the lower of station and car limits; AC runs at
 * the onboard charger's limit. 10% is added for charging losses.
 */
export function estimate(v: Vehicle, soc: number, target: number, stationKw: number, stationDc: boolean, fee: string): Estimate {
  const kwh = Math.max(0, (target - soc) * v.batteryKwh);
  const dc = stationDc && v.maxDcKw > 0;
  const kw = dc ? Math.min(stationKw || 50, v.maxDcKw) * 0.75 : Math.min(stationKw || 7.4, v.maxAcKw);
  const { rate, stated } = tariffFrom(fee, dc);
  return { minutes: kw > 0 ? (kwh / kw) * 60 : 0, kwh, cost: (kwh / 0.9) * rate, kw, dc, tariffStated: stated };
}
