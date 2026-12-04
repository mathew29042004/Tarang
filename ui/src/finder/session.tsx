// A charging session timer, like the wait/charge timers in Tata EZ Charge and Statiq: it shows
// the estimated battery level, energy and cost as the minutes pass, survives a page reload
// (localStorage), and raises a browser notification when the target is reached so the driver can
// move the car (idle fees apply at many Indian chargers). It is an estimate from the station's
// power and the car's limits, not a reading from the charger, and says so.

import { useEffect, useState } from "react";

export type Session = {
  stationId: string; name: string; startMs: number;
  fromSoc: number; toSoc: number; minutes: number; kwh: number; cost: number;
};

const KEY = "tarang.session";

export function startSession(s: Session): Session {
  localStorage.setItem(KEY, JSON.stringify(s));
  if ("Notification" in window && Notification.permission === "default") void Notification.requestPermission();
  return s;
}

const fmt = (m: number) => (m < 60 ? `${Math.max(0, Math.round(m))} min` : `${Math.floor(m / 60)} h ${Math.round(m % 60)} min`);

export function ChargeTimer({ session: s, onEnd }: { session: Session; onEnd: () => void }) {
  const [now, setNow] = useState(Date.now());
  const [notified, setNotified] = useState(false);
  useEffect(() => { const t = setInterval(() => setNow(Date.now()), 1000); return () => clearInterval(t); }, []);
  const elapsed = (now - s.startMs) / 60000;
  const frac = s.minutes > 0 ? Math.min(1, elapsed / s.minutes) : 1;
  const soc = s.fromSoc + (s.toSoc - s.fromSoc) * frac;
  const done = frac >= 1;
  useEffect(() => {
    if (done && !notified) {
      setNotified(true);
      if ("Notification" in window && Notification.permission === "granted") {
        new Notification("Charging should be done", { body: `${s.name}: about ${Math.round(s.toSoc * 100)}%. Move the car to avoid idle fees.` });
      }
      navigator.vibrate?.([200, 100, 200]);
    }
  }, [done, notified, s]);
  return (
    <div className={`card session ${done ? "session-done" : ""}`} role="status" aria-live="polite">
      <div className="session-row">
        <b>{done ? "Charging should be done" : "Charging"}</b>
        <span className="muted small">{s.name}</span>
        <button onClick={onEnd}>{done ? "Done" : "Stop"}</button>
      </div>
      <div className="session-bar"><div style={{ width: `${Math.round(soc * 100)}%` }} /></div>
      <div className="small">
        about <b>{Math.round(soc * 100)}%</b> · {(s.kwh * frac).toFixed(1)} kWh · ₹{Math.round(s.cost * frac)} so far ·
        {done ? ` finished ${fmt(elapsed - s.minutes)} ago` : ` ${fmt(s.minutes - elapsed)} to ${Math.round(s.toSoc * 100)}%`}
        <span className="muted"> (estimate from station and car limits; the charger's own app shows the real figures)</span>
      </div>
    </div>
  );
}
