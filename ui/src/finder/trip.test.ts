import { describe, expect, it } from "vitest";
import { haversineKm, plan, type Placed } from "./trip";
import { stretchFactor } from "./conditions";
import { openNow } from "./hours";
import { compatibility, estimate, family, VEHICLES } from "./vehicles";

const st = (id: string, alongKm: number, dc: boolean, kw = dc ? 60 : 7.4, detourKm = 0): Placed =>
  ({ id, name: id, lon: 0, lat: 0, dc, kw, alongKm, detourKm });

// Minutes to charge a 45 kWh car: DC at 45 kW average, AC at 7.2 kW.
const mins = (c: Placed, from: number, to: number) => ((to - from) * 45) / (c.dc ? 45 : 7.2) * 60;

describe("plan", () => {
  it("needs no stop when the battery covers the trip with reserve", () => {
    const p = plan(100, [st("a", 50, true)], 300, 0.6, 0.1, 0.8, mins);
    expect(p.ok).toBe(true);
    expect(p.stops).toHaveLength(0);
    expect(p.arriveSoc).toBeCloseTo(0.6 - 100 / 300, 5);
  });

  it("prefers one DC stop over a slow AC stop", () => {
    // 60% of 300 km minus 10% reserve and 3% margin reaches 141 km.
    const p = plan(340, [st("ac", 130, false), st("dc", 140, true)], 300, 0.6, 0.1, 0.8, mins);
    expect(p.ok).toBe(true);
    expect(p.stops.map((s) => s.id)).toEqual(["dc"]);
    // Charges only what the last leg needs: 200 km / 300 km + 10% reserve.
    expect(p.stops[0].departSoc).toBeCloseTo(200 / 300 + 0.1, 5);
    expect(p.arriveSoc).toBeCloseTo(0.1, 5);
  });

  it("never departs a DC charger above the DC cap", () => {
    const p = plan(500, [st("d1", 120, true), st("d2", 300, true)], 300, 0.6, 0.1, 0.8, mins);
    expect(p.ok).toBe(true);
    for (const s of p.stops) if (s.dc) expect(s.departSoc).toBeLessThanOrEqual(0.8 + 1e-9);
  });

  it("fills up at a fast charger when the next one is slow", () => {
    // From km 100 the only later charger is AC at km 250; topping up more at the DC saves AC time.
    const p = plan(420, [st("dc", 100, true), st("ac", 250, false)], 300, 0.5, 0.1, 0.8, mins);
    expect(p.ok).toBe(true);
    const dc = p.stops.find((s) => s.id === "dc")!;
    expect(dc.departSoc).toBeCloseTo(0.8, 5);
    const total = p.stops.reduce((a, s) => a + s.chargeMin, 0);
    expect(total).toBeCloseTo(p.chargeMin, 5);
  });

  it("reports where a charging gap starts", () => {
    const p = plan(600, [st("a", 100, true)], 300, 0.5, 0.1, 0.8, mins);
    expect(p.ok).toBe(false);
    expect(p.gapFromKm).toBe(100);
  });

  it("counts detours in the leg distance", () => {
    // 0.5·300 = 150 km of usable range minus reserve and margin = 111 km: the 5 km detour breaks it.
    const near = plan(300, [st("a", 108, true)], 300, 0.5, 0.1, 0.8, mins);
    const far = plan(300, [st("a", 108, true, 60, 5)], 300, 0.5, 0.1, 0.8, mins);
    expect(near.ok).toBe(true);
    expect(far.ok).toBe(false);
  });
});

describe("stretchFactor", () => {
  const wh = 120;
  it("is 1 on flat roads in calm, mild weather", () => {
    expect(stretchFactor(10, 0, 0, 25, 0, wh)).toBeCloseTo(1, 6);
  });
  it("charges climbing at 85% efficiency and refunds 60% downhill", () => {
    const potWh = (1750 * 9.81 * 500) / 3600;
    expect(stretchFactor(10, 500, 0, 25, 0, wh)).toBeCloseTo(1 + potWh / 0.85 / (wh * 10), 6);
    expect(stretchFactor(10, -100, 0, 25, 0, wh)).toBeCloseTo(1 - (potWh / 5) * 0.6 / (wh * 10), 6);
  });
  it("makes headwind cost more than tailwind", () => {
    expect(stretchFactor(10, 0, 20, 25, 0, wh)).toBeGreaterThan(1);
    expect(stretchFactor(10, 0, -20, 25, 0, wh)).toBeLessThan(1);
  });
  it("adds heat, cold and rain penalties", () => {
    expect(stretchFactor(10, 0, 0, 42, 0, wh)).toBeCloseTo(1.07, 6);
    expect(stretchFactor(10, 0, 0, 8, 0, wh)).toBeCloseTo(1.1, 6);
    expect(stretchFactor(10, 0, 0, 25, 2, wh)).toBeCloseTo(1.05, 6);
  });
  it("never goes below 0.3 on long descents", () => {
    expect(stretchFactor(5, -2000, 0, 25, 0, wh)).toBe(0.3);
  });
});

describe("haversineKm", () => {
  it("measures Chennai to Bengaluru at about 290 km in a straight line", () => {
    expect(haversineKm([80.2707, 13.0827], [77.5946, 12.9716])).toBeGreaterThan(285);
    expect(haversineKm([80.2707, 13.0827], [77.5946, 12.9716])).toBeLessThan(295);
  });
});

describe("openNow", () => {
  // 2026-12-04 is a Friday; 12:00 IST = 06:30 UTC.
  const fri = new Date(Date.UTC(2026, 11, 4, 6, 30));
  it("reads common forms", () => {
    expect(openNow("24/7", fri)).toBe("open");
    expect(openNow("06:00-22:00", fri)).toBe("open");
    expect(openNow("Mo-Th 08:00-20:00; Fr off", fri)).toBe("closed");
    expect(openNow("Sa,Su 09:00-18:00", fri)).toBe("closed");
    expect(openNow("13:00-02:00", fri)).toBe("closed");
    expect(openNow("sunrise-sunset", fri)).toBe("unknown");
    expect(openNow("", fri)).toBe("unknown");
  });
});

describe("vehicles", () => {
  const nexon = VEHICLES[0];
  it("maps connector names to families", () => {
    expect(family("CCS (Type 2)")).toBe("ccs2");
    expect(family("Bharat DC-001")).toBe("gbt");
    expect(family("Type 2 (Socket Only)")).toBe("type2");
    expect(family("CHAdeMO")).toBe("chademo");
  });
  it("judges compatibility", () => {
    expect(compatibility([{ type: "CCS2" }], nexon)).toBe("yes");
    expect(compatibility([{ type: "CHAdeMO" }], nexon)).toBe("no");
    expect(compatibility([], nexon)).toBe("unknown");
  });
  it("estimates DC time and stated tariffs", () => {
    const e = estimate(nexon, 0.2, 0.8, 60, true, "₹18/kWh");
    expect(e.kwh).toBeCloseTo(27, 6);
    expect(e.kw).toBeCloseTo(45, 6);       // 75% of min(60, 60)
    expect(e.minutes).toBeCloseTo(36, 6);
    expect(e.tariffStated).toBe(true);
    expect(e.cost).toBeCloseTo((27 / 0.9) * 18, 6);
  });
});
