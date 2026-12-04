import { useEffect, useRef } from "react";
import * as maplibregl from "maplibre-gl";
type GeoJSONSource = maplibregl.GeoJSONSource;
import "maplibre-gl/dist/maplibre-gl.css";
// MapLibre 6 runs its tile worker from a separate module; let Vite bundle it.
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url";

maplibregl.setWorkerUrl(workerUrl);
import type { GridEvent, Substation } from "./api";

type Props = {
  substations: Substation[];
  flashes: GridEvent[];
  selected: string | null;
  onSelect: (id: string) => void;
  dark: boolean;
};

// Free vector basemap, no key. If it cannot be reached the map still shows the
// substations on a plain background.
const STYLE_LIGHT = "https://tiles.openfreemap.org/styles/positron";
const STYLE_DARK = "https://tiles.openfreemap.org/styles/dark";

function toGeoJSON(subs: Substation[], selected: string | null): GeoJSON.FeatureCollection {
  return {
    type: "FeatureCollection",
    features: subs.map((s) => ({
      type: "Feature",
      geometry: { type: "Point", coordinates: [s.lon, s.lat] },
      properties: {
        id: s.id, name: s.name, city: s.city,
        load: s.load_kw ?? 0, solar: s.solar_kw ?? 0,
        status: s.critical ? "critical" : (s.events_30m ?? 0) > 0 ? "warning" : "ok",
        selected: s.id === selected ? 1 : 0,
      },
    })),
  };
}

/**
 * Substations on a map of Tamil Nadu. Circle area follows load; a ring marks the
 * status (critical / recent events). New events flash at their location.
 */
export function MapView({ substations, flashes, selected, onSelect, dark }: Props) {
  const box = useRef<HTMLDivElement>(null);
  const map = useRef<maplibregl.Map | null>(null);
  const ready = useRef(false);
  const latest = useRef({ substations, selected });
  latest.current = { substations, selected };

  useEffect(() => {
    if (!box.current) return;
    const m = new maplibregl.Map({
      container: box.current,
      style: dark ? STYLE_DARK : STYLE_LIGHT,
      center: [78.4, 10.9],
      zoom: 6.1,
      attributionControl: { compact: true },
    });
    map.current = m;
    // If the basemap style cannot be fetched (offline, blocked), fall back to a
    // plain background so the substation layers still load.
    const fallback = setTimeout(() => {
      if (!m.isStyleLoaded()) {
        m.setStyle({ version: 8, sources: {}, layers: [{ id: "bg", type: "background",
          paint: { "background-color": dark ? "#1a1a19" : "#f4f3f0" } }] });
      }
    }, 6000);
    m.once("load", () => clearTimeout(fallback));
    m.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-right");
    const popup = new maplibregl.Popup({ closeButton: false, closeOnClick: false, offset: 10 });

    m.on("load", () => {
      m.addSource("subs", { type: "geojson", data: toGeoJSON(latest.current.substations, latest.current.selected) });
      m.addSource("flash", { type: "geojson", data: { type: "FeatureCollection", features: [] } });
      m.addLayer({
        id: "subs-fill", type: "circle", source: "subs",
        paint: {
          "circle-radius": ["interpolate", ["linear"], ["sqrt", ["get", "load"]], 0, 4, 60, 20, 120, 34],
          "circle-color": dark ? "#3987e5" : "#2a78d6",
          "circle-opacity": 0.55,
          "circle-stroke-width": ["case", ["==", ["get", "selected"], 1], 3, ["==", ["get", "status"], "ok"], 1, 2.5],
          "circle-stroke-color": ["match", ["get", "status"], "critical", "#d03b3b", "warning", "#fab219",
            dark ? "#f0efec" : "#0b0b0b"],
        },
      });
      m.addLayer({
        id: "flash", type: "circle", source: "flash",
        paint: { "circle-radius": 26, "circle-color": "#d03b3b", "circle-opacity": 0.25,
          "circle-stroke-color": "#d03b3b", "circle-stroke-width": 2 },
      });
      m.on("click", "subs-fill", (e) => {
        const id = e.features?.[0]?.properties?.id;
        if (id) onSelect(String(id));
      });
      m.on("mousemove", "subs-fill", (e) => {
        m.getCanvas().style.cursor = "pointer";
        const p = e.features?.[0]?.properties;
        if (!p) return;
        popup.setLngLat(e.lngLat).setHTML(
          `<b>${p.name}</b><br>${(Number(p.load) / 1000).toFixed(2)} MW load · ${(Number(p.solar) / 1000).toFixed(2)} MW solar`,
        ).addTo(m);
      });
      m.on("mouseleave", "subs-fill", () => { m.getCanvas().style.cursor = ""; popup.remove(); });
      ready.current = true;
    });
    m.on("error", () => { /* basemap tiles unreachable: keep the data layers */ });
    return () => { ready.current = false; m.remove(); };
  }, [dark]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    if (!ready.current || !map.current) return;
    (map.current.getSource("subs") as GeoJSONSource | undefined)?.setData(toGeoJSON(substations, selected));
  }, [substations, selected]);

  useEffect(() => {
    if (!ready.current || !map.current) return;
    const recent = flashes.filter((f) => Date.now() - f.detected_ms < 8000 && f.lat && f.lon);
    (map.current.getSource("flash") as GeoJSONSource | undefined)?.setData({
      type: "FeatureCollection",
      features: recent.map((f) => ({ type: "Feature", geometry: { type: "Point", coordinates: [f.lon, f.lat] }, properties: {} })),
    });
  }, [flashes]);

  return <div ref={box} className="map" aria-label="Map of substations" />;
}
