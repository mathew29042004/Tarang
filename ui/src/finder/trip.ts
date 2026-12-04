// Trip planning with charging stops, in the browser.
//
// The road route comes from the public OSRM router (OpenStreetMap data). Chargers within a
// corridor of the route are placed by how far along the route they are; a greedy planner then
// drives as far as the battery safely allows and stops at the furthest suitable charger before
// running low, charges to 80% and repeats. That is how ABRP-style planners behave in essence,
// without their per-model consumption curves.

export type LonLat = [number, number];

export type Route = { coords: LonLat[]; km: number; minutes: number; source: "osrm" | "straight-line" };

export function haversineKm(a: LonLat, b: LonLat): number {
  const r = 6371, rad = Math.PI / 180;
  const dLat = (b[1] - a[1]) * rad, dLon = (b[0] - a[0]) * rad;
  const h = Math.sin(dLat / 2) ** 2 + Math.cos(a[1] * rad) * Math.cos(b[1] * rad) * Math.sin(dLon / 2) ** 2;
  return 2 * r * Math.asin(Math.sqrt(h));
}

export async function route(from: LonLat, to: LonLat): Promise<Route> {
  const url = `https://router.project-osrm.org/route/v1/driving/${from[0]},${from[1]};${to[0]},${to[1]}?overview=full&geometries=geojson`;
  try {
    const ctl = new AbortController();
    const t = setTimeout(() => ctl.abort(), 15000);
    const r = await fetch(url, { signal: ctl.signal });
    clearTimeout(t);
    const j = await r.json();
    const rt = j.routes?.[0];
    if (rt) return { coords: rt.geometry.coordinates, km: rt.distance / 1000, minutes: rt.duration / 60, source: "osrm" };
  } catch { /* fall back below */ }
  // Without the router: a straight line, with distance and time scaled to typical Indian roads.
  const km = haversineKm(from, to) * 1.3;
  return { coords: [from, to], km, minutes: (km / 45) * 60, source: "straight-line" };
}

export type Candidate = { id: string; lon: number; lat: number; dc: boolean; kw: number; name: string };

export type Placed = Candidate & { alongKm: number; detourKm: number; roadKm?: number };

/** Places chargers along the route: distance along it and detour to reach it. */
export function placeAlong(r: Route, cands: Candidate[], corridorKm: number): Placed[] {
  // Densify straight segments so long legs still get nearby points.
  const pts: LonLat[] = [];
  for (let i = 0; i < r.coords.length - 1; i++) {
    const a = r.coords[i], b = r.coords[i + 1];
    const n = Math.max(1, Math.ceil(haversineKm(a, b) / 2));
    for (let k = 0; k < n; k++) pts.push([a[0] + ((b[0] - a[0]) * k) / n, a[1] + ((b[1] - a[1]) * k) / n]);
  }
  pts.push(r.coords[r.coords.length - 1]);
  const cum = [0];
  for (let i = 1; i < pts.length; i++) cum.push(cum[i - 1] + haversineKm(pts[i - 1], pts[i]));
  const scale = r.km / (cum[cum.length - 1] || 1); // match the router's road distance
  const out: Placed[] = [];
  for (const c of cands) {
    let best = Infinity, at = 0;
    for (let i = 0; i < pts.length; i += 1) {
      const d = haversineKm(pts[i], [c.lon, c.lat]);
      if (d < best) { best = d; at = i; }
    }
    if (best <= corridorKm) out.push({ ...c, alongKm: cum[at] * scale, detourKm: best * 1.3 });
  }
  return out.sort((a, b) => a.alongKm - b.alongKm);
}

export type Stop = Placed & { arriveSoc: number; departSoc: number; chargeMin: number };

export type Plan = {
  stops: Stop[];
  arriveSoc: number;
  chargeMin: number;
  ok: boolean;
  gapFromKm?: number;   // where no reachable charger was found
};

/**
 * Least-time plan over the chargers placed along the route (a label-setting search, like
 * Dijkstra over (charger, battery level) states).
 *
 * At each stop the car charges only as much as the next leg needs plus the reserve (and a 3%
 * margin), never above 80% on DC (charging slows sharply after that) or 100% on AC. The cost of a
 * plan is charging time plus the extra driving to reach chargers off the route; driving along
 * the route itself is the same for every plan. rangeKm is the usable real-world range at 100%.
 */
export function plan(totalKm: number, placed: Placed[], rangeKm: number, soc: number, reserve: number, dcCap: number,
                     chargeMinutes: (c: Placed, from: number, to: number) => number): Plan {
  type Label = { node: number; arrive: number; cost: number; prev: Label | null; depart: number; chargeMin: number };
  const n = placed.length;
  const END = n, MARGIN = 0.03, SPEED_KMH = 45;
  const along = (i: number) => (i < 0 ? 0 : i === END ? totalKm : placed[i].alongKm);
  const detour = (i: number) => (i < 0 || i === END ? 0 : placed[i].detourKm);
  const cap = (i: number) => (i < 0 ? soc : placed[i].dc ? Math.max(dcCap, 0) : 1.0);
  const bucket = (x: number) => Math.round(x * 40); // 2.5% steps keep the search small

  const start: Label = { node: -1, arrive: soc, cost: 0, prev: null, depart: soc, chargeMin: 0 };
  const best = new Map<string, number>();
  const queue: Label[] = [start];
  let furthest = 0;
  while (queue.length) {
    queue.sort((a, b) => a.cost - b.cost);
    const cur = queue.shift()!;
    if (cur.node === END) {
      const stops: Stop[] = [];
      let total = 0;
      for (let l: Label | null = cur.prev; l && l.node >= 0; l = l.prev) {
        if (l.chargeMin > 0) {
          stops.unshift({ ...placed[l.node], arriveSoc: l.arrive, departSoc: l.depart, chargeMin: l.chargeMin });
          total += l.chargeMin;
        }
      }
      return { stops, arriveSoc: cur.arrive, chargeMin: total, ok: true };
    }
    const key = `${cur.node}:${bucket(cur.arrive)}`;
    if ((best.get(key) ?? Infinity) < cur.cost) continue;
    furthest = Math.max(furthest, along(cur.node));
    for (let j = cur.node + 1; j <= END; j++) {
      const leg = along(j) - along(cur.node) + detour(cur.node) + detour(j);
      if (leg <= 0 && j !== END) continue;
      const need = leg / rangeKm + reserve + (j === END ? 0 : MARGIN);
      if (need > cap(cur.node) + 1e-9) {
        if (along(j) - along(cur.node) > rangeKm) break; // nothing further can be reachable either
        continue;
      }
      // Either charge just enough for this leg, or fill to the cap here (worth it at a fast DC
      // charger when the next charger along is slow).
      const options = [Math.max(cur.arrive, need)];
      if (cur.node >= 0 && cap(cur.node) > options[0] + 0.05) options.push(cap(cur.node));
      for (const depart of options) {
        const mins = depart > cur.arrive + 1e-9 && cur.node >= 0 ? chargeMinutes(placed[cur.node], cur.arrive, depart) : 0;
        if (depart > cur.arrive + 1e-9 && cur.node < 0) continue; // cannot charge at the start
        const here: Label = { ...cur, depart, chargeMin: mins };
        const next: Label = { node: j, arrive: depart - leg / rangeKm, prev: here,
          cost: cur.cost + mins + (detour(j) / SPEED_KMH) * 60, depart: 0, chargeMin: 0 };
        const k = `${j}:${bucket(next.arrive)}`;
        if (next.cost < (best.get(k) ?? Infinity)) {
          best.set(k, next.cost);
          queue.push(next);
        }
      }
    }
  }
  return { stops: [], arriveSoc: 0, chargeMin: 0, ok: false, gapFromKm: furthest };
}

/** A circle (as a polygon) of radius km, for the reachable-range ring. */
export function circle(center: LonLat, km: number, steps = 96): LonLat[] {
  const out: LonLat[] = [];
  const latR = km / 110.574;
  const lonR = km / (111.32 * Math.cos((center[1] * Math.PI) / 180));
  for (let i = 0; i <= steps; i++) {
    const a = (i / steps) * 2 * Math.PI;
    out.push([center[0] + lonR * Math.cos(a), center[1] + latR * Math.sin(a)]);
  }
  return out;
}
