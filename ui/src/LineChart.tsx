import { useMemo, useRef, useState } from "react";
import type { Point } from "./api";

export type Series = { key: string; label: string; color: string; dashed?: boolean };

type Props = {
  data: Point[];
  series: Series[];
  unit: string;
  height?: number;
  digits?: number;
  /** Shaded allowed band, e.g. the 49.90–50.05 Hz frequency band. */
  band?: { lo: number; hi: number; label: string };
  timeFormat?: "minute" | "second";
  emptyText?: string;
};

const fmtTime = (ms: number, mode: "minute" | "second") =>
  new Date(ms).toLocaleTimeString("en-IN", {
    timeZone: "Asia/Kolkata", hour: "2-digit", minute: "2-digit",
    second: mode === "second" ? "2-digit" : undefined, hour12: false,
  });

function niceTicks(lo: number, hi: number, n = 4): number[] {
  if (!(hi > lo)) return [lo];
  const raw = (hi - lo) / n;
  const mag = Math.pow(10, Math.floor(Math.log10(raw)));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * mag).find((s) => s >= raw) ?? raw;
  const out: number[] = [];
  for (let v = Math.ceil(lo / step) * step; v <= hi + 1e-9; v += step) out.push(+v.toFixed(10));
  return out;
}

/**
 * Small SVG line chart: one y-axis, 2px lines, recessive grid, a crosshair
 * tooltip, a legend for two or more series and a direct label at each line end.
 */
export function LineChart({ data, series, unit, height = 180, digits = 1, band, timeFormat = "minute", emptyText }: Props) {
  const ref = useRef<SVGSVGElement>(null);
  const [hover, setHover] = useState<number | null>(null);
  const W = 640, H = height, L = 48, R = series.length > 1 ? 74 : 16, T = 10, B = 24;

  const geo = useMemo(() => {
    if (data.length < 2) return null;
    const xs = data.map((d) => d.ts);
    const x0 = xs[0], x1 = xs[xs.length - 1];
    let lo = Infinity, hi = -Infinity;
    for (const d of data) for (const s of series) {
      const v = d[s.key];
      if (v == null || Number.isNaN(v)) continue;
      lo = Math.min(lo, v); hi = Math.max(hi, v);
    }
    if (band) { lo = Math.min(lo, band.lo); hi = Math.max(hi, band.hi); }
    if (!band && lo > 0) lo = 0; // magnitudes start at zero
    const pad = (hi - lo) * 0.08 || 1;
    if (band || lo < 0) lo -= pad;
    hi += pad;
    const sx = (t: number) => L + ((t - x0) / (x1 - x0 || 1)) * (W - L - R);
    const sy = (v: number) => T + (1 - (v - lo) / (hi - lo)) * (H - T - B);
    return { x0, x1, lo, hi, sx, sy, ticks: niceTicks(lo, hi) };
  }, [data, series, band, H, R]);

  if (!geo) {
    return <div className="chart-empty" style={{ height }}>{emptyText ?? "Waiting for data…"}</div>;
  }
  const { sx, sy, ticks, x0, x1 } = geo;
  const xTicks = [x0, x0 + (x1 - x0) / 2, x1];

  const onMove = (e: React.PointerEvent) => {
    const svg = ref.current;
    if (!svg) return;
    const r = svg.getBoundingClientRect();
    const px = ((e.clientX - r.left) / r.width) * W;
    let best = 0, bestD = Infinity;
    data.forEach((d, i) => {
      const dd = Math.abs(sx(d.ts) - px);
      if (dd < bestD) { bestD = dd; best = i; }
    });
    setHover(best);
  };

  const h = hover != null ? data[hover] : null;
  const last = data[data.length - 1];

  return (
    <div className="chart">
      {series.length > 1 && (
        <div className="legend">
          {series.map((s) => (
            <span key={s.key}><i style={{ background: s.color }} />{s.label}</span>
          ))}
        </div>
      )}
      <div className="chart-plot">
        <svg ref={ref} viewBox={`0 0 ${W} ${H}`} role="img" aria-label={series.map((s) => s.label).join(", ")}
             onPointerMove={onMove} onPointerLeave={() => setHover(null)}>
          {band && (
            <g>
              <rect x={L} width={W - L - R} y={sy(band.hi)} height={sy(band.lo) - sy(band.hi)} className="band" />
              <text x={W - R - 4} y={sy(band.hi) - 4} className="axis" textAnchor="end">{band.label}</text>
            </g>
          )}
          {ticks.map((t) => (
            <g key={t}>
              <line x1={L} x2={W - R} y1={sy(t)} y2={sy(t)} className="grid" />
              <text x={L - 6} y={sy(t) + 4} className="axis" textAnchor="end">{t.toFixed(digits > 2 ? 2 : digits === 0 ? 0 : 1)}</text>
            </g>
          ))}
          {xTicks.map((t, i) => (
            <text key={i} x={sx(t)} y={H - 6} className="axis" textAnchor={i === 0 ? "start" : i === 2 ? "end" : "middle"}>
              {fmtTime(t, timeFormat)}
            </text>
          ))}
          {series.map((s) => {
            const pts = data.filter((d) => d[s.key] != null).map((d) => `${sx(d.ts).toFixed(1)},${sy(d[s.key]).toFixed(1)}`);
            return <polyline key={s.key} points={pts.join(" ")} fill="none" stroke={s.color} strokeWidth={2}
                             strokeDasharray={s.dashed ? "5 4" : undefined}
                             strokeLinejoin="round" strokeLinecap="round" />;
          })}
          {series.length > 1 && series.map((s) => last[s.key] != null && (
            <text key={s.key} x={W - R + 6} y={sy(last[s.key]) + 4} className="direct">{s.label}</text>
          ))}
          {h && (
            <g>
              <line x1={sx(h.ts)} x2={sx(h.ts)} y1={T} y2={H - B} className="crosshair" />
              {series.map((s) => h[s.key] != null && (
                <circle key={s.key} cx={sx(h.ts)} cy={sy(h[s.key])} r={4} fill={s.color} className="dot" />
              ))}
            </g>
          )}
        </svg>
        {h && (
          <div className="tooltip" style={{ left: `${(sx(h.ts) / W) * 100}%` }}>
            <div className="tt-time">{fmtTime(h.ts, timeFormat)} IST</div>
            {series.map((s) => (
              <div key={s.key} className="tt-row">
                <i style={{ background: s.color }} />
                <span>{s.label}</span>
                <b>{h[s.key] == null ? "–" : h[s.key].toFixed(digits)} {unit}</b>
              </div>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}
