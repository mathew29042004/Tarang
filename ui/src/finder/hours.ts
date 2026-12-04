// Minimal OpenStreetMap opening_hours reader: enough for the forms used on Indian chargers
// ("24/7", "06:00-22:00", "Mo-Sa 08:00-20:00; Su 09:00-18:00"). Anything else is "unknown".

const DAYS = ["Su", "Mo", "Tu", "We", "Th", "Fr", "Sa"];

function dayInRange(spec: string, day: number): boolean {
  for (const part of spec.split(",")) {
    const [a, b] = part.trim().split("-");
    const ia = DAYS.indexOf(a), ib = b ? DAYS.indexOf(b) : ia;
    if (ia < 0 || ib < 0) continue;
    if (ia <= ib ? day >= ia && day <= ib : day >= ia || day <= ib) return true;
  }
  return false;
}

const toMin = (t: string) => { const [h, m] = t.split(":").map(Number); return h * 60 + (m || 0); };

export type OpenState = "open" | "closed" | "unknown";

export function openNow(hours: string, now: Date = new Date()): OpenState {
  if (!hours) return "unknown";
  const h = hours.trim();
  if (h === "24/7" || /^mo-su 00:00-24:00$/i.test(h)) return "open";
  // India time, whatever the browser's zone.
  const ist = new Date(now.getTime() + (now.getTimezoneOffset() + 330) * 60000);
  const day = ist.getDay(), mins = ist.getHours() * 60 + ist.getMinutes();
  let matchedAny = false;
  for (const rule of h.split(";")) {
    const r = rule.trim();
    const m = r.match(/^(?:([A-Z][a-z](?:[-,][A-Z][a-z])*)\s+)?((?:\d{1,2}:\d{2}-\d{1,2}:\d{2},?\s*)+|off)$/);
    if (!m) return "unknown";
    matchedAny = true;
    if (m[1] && !dayInRange(m[1], day)) continue;
    if (m[2] === "off") return "closed";
    for (const span of m[2].split(",")) {
      const [a, b] = span.trim().split("-");
      if (!a || !b) continue;
      const s = toMin(a), e = toMin(b);
      if (s <= e ? mins >= s && mins < e : mins >= s || mins < e) return "open";
    }
  }
  return matchedAny ? "closed" : "unknown";
}
