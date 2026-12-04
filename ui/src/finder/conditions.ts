// Live conditions along a route: elevation, temperature, wind and rain from Open-Meteo (free, no
// key), turned into an energy factor per stretch of road. This is what makes ABRP-style planners
// better than "range ÷ distance": a climb to Ooty or a strong headwind on the Bengaluru highway
// costs real kilowatt-hours that a flat estimate misses.
//
// Model (deliberately simple and stated in the UI):
//  * Flat, calm consumption = battery ÷ real-world range (the 75% allowance already includes AC).
//  * Climbing costs m·g·h at 85% drivetrain efficiency; descending gives back 60% of that.
//  * Head/tail wind changes aerodynamic drag, about half of highway consumption at ~70 km/h:
//    factor = 0.5 + 0.5·((v + headwind) / v)², headwind = wind speed × cos(wind-from − heading).
//  * Heat above 32 °C: +0.7% per degree (AC working harder); below 18 °C: +1% per degree.
//  * Rain: +5% (rolling resistance on wet roads).

import { haversineKm, type LonLat, type Route } from "./trip";

export type Sample = { km: number; lonlat: LonLat; elev: number; temp: number; windKmh: number; windFrom: number; rain: number };

export type Conditions = {
  samples: Sample[];
  climbM: number;
  descentM: number;
  avgTemp: number;
  avgHeadwindKmh: number;
  rainy: boolean;
  energyFactor: number;      // whole-route energy ÷ flat, calm energy
  /** Maps distance along the road to "flat, calm equivalent" distance. */
  equivKm: (roadKm: number) => number;
};

const MASS_KG = 1750;          // car + two people + luggage
const G = 9.81;
const V_KMH = 70;

function bearing(a: LonLat, b: LonLat): number {
  const rad = Math.PI / 180;
  const y = Math.sin((b[0] - a[0]) * rad) * Math.cos(b[1] * rad);
  const x = Math.cos(a[1] * rad) * Math.sin(b[1] * rad) - Math.sin(a[1] * rad) * Math.cos(b[1] * rad) * Math.cos((b[0] - a[0]) * rad);
  return (Math.atan2(y, x) / rad + 360) % 360;
}

/** Evenly spaced points along the route (by road distance), at most `n`. */
export function samplePoints(r: Route, stepKm: number, n: number): { km: number; lonlat: LonLat }[] {
  const cum = [0];
  for (let i = 1; i < r.coords.length; i++) cum.push(cum[i - 1] + haversineKm(r.coords[i - 1], r.coords[i]));
  const total = cum[cum.length - 1] || 1;
  const scale = r.km / total;
  const count = Math.min(n, Math.max(2, Math.ceil(r.km / stepKm) + 1));
  const out: { km: number; lonlat: LonLat }[] = [];
  let seg = 0;
  for (let k = 0; k < count; k++) {
    const target = (total * k) / (count - 1);
    while (seg < cum.length - 2 && cum[seg + 1] < target) seg++;
    const a = r.coords[seg], b = r.coords[Math.min(seg + 1, r.coords.length - 1)];
    const span = cum[seg + 1] - cum[seg] || 1;
    const t = Math.min(1, Math.max(0, (target - cum[seg]) / span));
    out.push({ km: target * scale, lonlat: [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t] });
  }
  return out;
}

async function getJSON(url: string): Promise<any> {
  const ctl = new AbortController();
  const t = setTimeout(() => ctl.abort(), 12000);
  try {
    const r = await fetch(url, { signal: ctl.signal });
    if (!r.ok) throw new Error(`${r.status}`);
    return await r.json();
  } finally { clearTimeout(t); }
}

/** Per-kilometre energy multiplier for one stretch, relative to flat and calm. */
export function stretchFactor(lenKm: number, dElevM: number, headwindKmh: number, temp: number, rain: number, whPerKm: number): number {
  if (lenKm <= 0) return 1;
  const flatWh = whPerKm * lenKm;
  const potWh = (MASS_KG * G * Math.abs(dElevM)) / 3600;
  const climbWh = dElevM > 0 ? potWh / 0.85 : -potWh * 0.6;
  const v = V_KMH, rel = Math.max(0, v + headwindKmh);
  const aero = 0.5 + 0.5 * (rel / v) ** 2;
  const heat = temp > 32 ? 1 + 0.007 * (temp - 32) : temp < 18 ? 1 + 0.01 * (18 - temp) : 1;
  const wet = rain > 0.2 ? 1.05 : 1;
  return Math.max(0.3, ((flatWh * aero * heat * wet) + climbWh) / flatWh);
}

export async function conditionsAlong(r: Route, whPerKm: number): Promise<Conditions> {
  const pts = samplePoints(r, 10, 100);
  const lat = pts.map((p) => p.lonlat[1].toFixed(4)).join(",");
  const lon = pts.map((p) => p.lonlat[0].toFixed(4)).join(",");
  const elevP = getJSON(`https://api.open-meteo.com/v1/elevation?latitude=${lat}&longitude=${lon}`);
  // Weather changes slowly in space: every few points is enough (and keeps the request small).
  const wIdx = pts.map((_, i) => i).filter((i) => i % 4 === 0 || i === pts.length - 1);
  const wLat = wIdx.map((i) => pts[i].lonlat[1].toFixed(3)).join(",");
  const wLon = wIdx.map((i) => pts[i].lonlat[0].toFixed(3)).join(",");
  const wxP = getJSON(`https://api.open-meteo.com/v1/forecast?latitude=${wLat}&longitude=${wLon}` +
    `&current=temperature_2m,wind_speed_10m,wind_direction_10m,precipitation&wind_speed_unit=kmh&timezone=Asia%2FKolkata`);
  const [elev, wx] = await Promise.all([elevP, wxP]);
  const elevs: number[] = elev.elevation ?? [];
  const wxList: any[] = Array.isArray(wx) ? wx : [wx];
  const wxAt = (i: number) => {
    let best = 0;
    for (let k = 0; k < wIdx.length; k++) if (Math.abs(wIdx[k] - i) < Math.abs(wIdx[best] - i)) best = k;
    return wxList[best]?.current ?? {};
  };
  const samples: Sample[] = pts.map((p, i) => {
    const c = wxAt(i);
    return { km: p.km, lonlat: p.lonlat, elev: elevs[i] ?? 0, temp: c.temperature_2m ?? 30,
      windKmh: c.wind_speed_10m ?? 0, windFrom: c.wind_direction_10m ?? 0, rain: c.precipitation ?? 0 };
  });

  // Cumulative equivalent distance at each sample.
  const eq = [0];
  let climb = 0, descent = 0, hwSum = 0;
  for (let i = 1; i < samples.length; i++) {
    const a = samples[i - 1], b = samples[i];
    const len = b.km - a.km;
    const d = b.elev - a.elev;
    if (d > 0) climb += d; else descent -= d;
    const heading = bearing(a.lonlat, b.lonlat);
    const head = b.windKmh * Math.cos(((b.windFrom - heading) * Math.PI) / 180);
    hwSum += head * len;
    eq.push(eq[i - 1] + len * stretchFactor(len, d, head, (a.temp + b.temp) / 2, Math.max(a.rain, b.rain), whPerKm));
  }
  const equivKm = (km: number) => {
    if (km <= 0) return 0;
    for (let i = 1; i < samples.length; i++) {
      if (km <= samples[i].km) {
        const t = (km - samples[i - 1].km) / ((samples[i].km - samples[i - 1].km) || 1);
        return eq[i - 1] + (eq[i] - eq[i - 1]) * t;
      }
    }
    return eq[eq.length - 1] + (km - samples[samples.length - 1].km);
  };
  return {
    samples, climbM: climb, descentM: descent,
    avgTemp: samples.reduce((a, s) => a + s.temp, 0) / samples.length,
    avgHeadwindKmh: hwSum / (r.km || 1),
    rainy: samples.some((s) => s.rain > 0.2),
    energyFactor: eq[eq.length - 1] / (r.km || 1),
    equivKm,
  };
}
