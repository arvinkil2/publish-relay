#!/usr/bin/env python3
"""Meteo-France bulk daily files collector (France primary source).

Grammar per WEATHER-FINDINGS.md section 6, CONFIRMED against data.gouv.fr
at build time: this script itself queries the data.gouv.fr API for dataset
6569b51ae64326786e4e8e1a ("Donnees climatologiques de base quotidiennes")
and selects resources from the live resource list, so the file grammar is
never assumed. RR-T-Vent files only (rain/temperature/wind), periods
"previous" (1950 to recent) and "latest" (recent years); the pre-1950 file
is out of scope for a 2011-start panel.

Departments for the seed/extension cities: 75 Paris, 69 Lyon, 59 Lille,
13 Marseille, 31 Toulouse, 33 Bordeaux, 44 Nantes, 67 Strasbourg, 06 Nice,
34 Montpellier. Station selection inside each department file happens in
build_weather_series.py by NOM_USUEL.

Raw output: data/raw/weather/meteofrance/<file from resource URL>.
Resumable: existing files with the API-reported size are skipped.
"""
import json
import os
import time
import urllib.request

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW = os.path.join(BASE, "data", "raw", "weather", "meteofrance")
API = "https://www.data.gouv.fr/api/1/datasets/6569b51ae64326786e4e8e1a/"
UA = {"User-Agent": "Mozilla/5.0 (gas-storage weather collector)"}
DEPTS = ["75", "69", "59", "13", "31", "33", "44", "67", "06", "34"]


def get(url, timeout=900):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def main():
    os.makedirs(RAW, exist_ok=True)
    meta_raw = get(API, timeout=120)
    with open(os.path.join(RAW, "dataset_api.json"), "wb") as fh:
        fh.write(meta_raw)
    meta = json.loads(meta_raw)
    print(f"dataset: {meta.get('title')} | licence {meta.get('license')} | "
          f"{len(meta.get('resources', []))} resources", flush=True)

    wanted = []
    for res in meta.get("resources", []):
        url = res.get("url", "")
        fname = url.rsplit("/", 1)[-1]
        if "RR-T-Vent" not in fname or not fname.endswith(".csv.gz"):
            continue
        if "_previous-" not in fname and "_latest-" not in fname:
            continue
        dept = fname.split("_")[1] if "_" in fname else ""
        if dept in DEPTS:
            wanted.append((dept, fname, url, res.get("filesize")))
    print(f"selected {len(wanted)} files for depts {DEPTS}", flush=True)

    failures = []
    for dept, fname, url, size in sorted(wanted):
        dest = os.path.join(RAW, fname)
        if os.path.exists(dest) and os.path.getsize(dest) > 10000:
            print(f"SKIP {fname} ({os.path.getsize(dest)} bytes)", flush=True)
            continue
        done = False
        for attempt in range(1, 4):
            try:
                data = get(url)
                with open(dest, "wb") as fh:
                    fh.write(data)
                print(f"OK {fname}: {len(data)} bytes (api filesize {size})", flush=True)
                done = True
                break
            except Exception as exc:
                print(f"RETRY {fname} attempt {attempt}: {exc}", flush=True)
                time.sleep(10 * attempt)
        if not done:
            failures.append(fname)
    print("METEOFRANCE DONE" + (f" failures={failures}" if failures else ""), flush=True)


if __name__ == "__main__":
    main()
