#!/usr/bin/env python3
"""GeoSphere Austria Data Hub collector (Austria primary source).

Grammar per WEATHER-FINDINGS.md section 7:
  GET https://dataset.api.hub.geosphere.at/v1/station/historical/klima-v1-1d
      ?parameters=t,tmax,tmin&station_ids=<ids>&start=<ISO>&end=<ISO>&format=csv
  Metadata from the same base + /metadata. Station IDs are dataset-specific,
  so they are pinned here from the klima-v1-1d metadata by station name and
  every match is logged (the findings verify Wien/Hohe Warte exists; a
  third-party ID is NOT carried across blindly).

Panel (name patterns): Wien-Hohe Warte, Graz-Universitaet, Linz-Stadt,
Salzburg-Flughafen, Innsbruck-Flugplatz, Klagenfurt-Flughafen.
Pull is chunked by station-year, far inside the published rate limits
(5 req/s, 240/h). Raw output: data/raw/weather/geosphere/<id>_<year>.json.

Format note (verified at build time, 2026-11-24): the API answers with a
JSON FeatureCollection even when format=csv is requested, so the JSON is
what is banked: top-level "timestamps" plus per-feature
properties.parameters.{t,tmax,tmin}.data arrays. Both station-id
namespaces in the metadata (long KLIMA ids such as 105 for Wien-Hohe
Warte and the TAWES-era duplicates such as 5904) resolve to the same
station and return identical data; the earliest-valid_from entry is used.
Resumable: existing non-empty JSON files are skipped.
"""
import json
import os
import time
import urllib.request

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW = os.path.join(BASE, "data", "raw", "weather", "geosphere")
API = "https://dataset.api.hub.geosphere.at/v1/station/historical/klima-v1-1d"
UA = {"User-Agent": "Mozilla/5.0 (gas-storage weather collector)"}
YEARS = range(2011, 2027)

# label -> list of acceptable name substrings, in preference order
PANEL = {
    "Wien-Hohe Warte": ["wien-hohe warte", "wien/hohe warte"],
    "Graz-Universitaet": ["graz-universitaet", "graz-universität"],
    "Linz-Stadt": ["linz-stadt", "linz/stadt"],
    "Salzburg": ["salzburg-flughafen", "salzburg"],
    "Innsbruck": ["innsbruck-flugplatz", "innsbruck-univ", "innsbruck"],
    "Klagenfurt": ["klagenfurt-flughafen", "klagenfurt"],
}


def get(url, timeout=180):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def station_entries(meta):
    """Yield (id, name, valid_from, valid_to) from either metadata shape."""
    out = []
    candidates = []
    if isinstance(meta, dict):
        if isinstance(meta.get("stations"), list):
            candidates = meta["stations"]
        elif isinstance(meta.get("features"), list):
            candidates = [f.get("properties", {}) for f in meta["features"]]
    for s in candidates:
        if not isinstance(s, dict):
            continue
        sid = s.get("id") or s.get("station_id") or s.get("stationId")
        name = s.get("name") or s.get("station_name") or ""
        vf = str(s.get("valid_from") or s.get("begin") or "")
        vt = str(s.get("valid_to") or s.get("end") or "")
        if sid is not None:
            out.append((str(sid), str(name), vf, vt))
    return out


def main():
    os.makedirs(RAW, exist_ok=True)
    meta_raw = get(API + "/metadata", timeout=300)
    with open(os.path.join(RAW, "klima-v1-1d_metadata.json"), "wb") as fh:
        fh.write(meta_raw)
    meta = json.loads(meta_raw)
    entries = station_entries(meta)
    print(f"metadata: {len(entries)} station entries", flush=True)

    chosen = {}
    for label, patterns in PANEL.items():
        best = None
        for pat in patterns:
            matches = [(sid, name, vf, vt) for sid, name, vf, vt in entries
                       if pat in name.lower()]
            # Prefer a series whose validity covers 2011..now; among those,
            # the earliest valid_from (the long KLIMA series, e.g. Wien-Hohe
            # Warte id 105 from 1775, over the later TAWES-era duplicate),
            # then the smallest numeric id.
            covering = [m for m in matches
                        if (not m[2] or m[2] <= "2011") and (not m[3] or m[3] >= "2026")]
            pool = covering or matches
            if pool:
                best = sorted(pool, key=lambda m: (
                    m[2] or "0000", int(m[0]) if m[0].isdigit() else 1 << 30))[0]
                break
        if best:
            chosen[best[0]] = (label, best[1])
            print(f"PANEL {label}: id={best[0]} name={best[1]} valid {best[2]}..{best[3]}",
                  flush=True)
        else:
            print(f"PANEL MISS {label}: no metadata match", flush=True)

    failures = []
    for sid, (label, _name) in sorted(chosen.items()):
        for year in YEARS:
            dest = os.path.join(RAW, f"{sid}_{year}.json")
            if os.path.exists(dest) and os.path.getsize(dest) > 200:
                print(f"SKIP {sid} {year}", flush=True)
                continue
            url = (f"{API}?parameters=t,tmax,tmin&station_ids={sid}"
                   f"&start={year}-01-01&end={year}-12-31")
            done = False
            for attempt in range(1, 4):
                try:
                    data = get(url)
                    payload = json.loads(data)
                    if "features" not in payload or "timestamps" not in payload:
                        raise ValueError(f"unexpected payload: {data[:120]!r}")
                    with open(dest, "wb") as fh:
                        fh.write(data)
                    print(f"OK {sid} ({label}) {year}: {len(data)} bytes", flush=True)
                    done = True
                    break
                except Exception as exc:
                    print(f"RETRY {sid} {year} attempt {attempt}: {exc}", flush=True)
                    time.sleep(5 * attempt)
            if not done:
                failures.append(f"{sid}_{year}")
            time.sleep(0.3)
    print("GEOSPHERE DONE" + (f" failures={failures}" if failures else ""), flush=True)


if __name__ == "__main__":
    main()
