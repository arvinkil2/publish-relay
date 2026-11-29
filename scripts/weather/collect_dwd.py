#!/usr/bin/env python3
"""DWD Climate Data Center collector (Germany primary source).

Grammar per WEATHER-FINDINGS.md section 4:
  base  https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/
  list  KL_Tageswerte_Beschreibung_Stationen.txt (same tree)
  hist  historical/tageswerte_KL_<id>_<begin>_<end>_hist.zip
  rec   recent/tageswerte_KL_<id>_akt.zip

Panel: seed stations by ID (Berlin-Dahlem 00403 picked over Tempelhof 00433
per findings section 10: one Berlin series, held fixed; Hamburg-Fuhlsbuettel
01975; Frankfurt/Main 01420; Muenchen-Stadt 03379) plus major population
centres matched by name from the station list. Every match is logged with
its ID and record span so the panel is auditable. Weights live in
build_weather_series.py.

Raw output: data/raw/weather/dwd/<zip filename>. Resumable: existing
non-empty zips are skipped.
"""
import os
import re
import time
import urllib.request

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW = os.path.join(BASE, "data", "raw", "weather", "dwd")
TREE = "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/"
UA = {"User-Agent": "Mozilla/5.0 (gas-storage weather collector)"}

SEED_BY_ID = {
    "00403": "Berlin-Dahlem",
    "01975": "Hamburg-Fuhlsbuettel",
    "01420": "Frankfurt/Main",
    "03379": "Muenchen-Stadt",
}
# city label -> station-name substring to find in the station list
# (the Cologne/Bonn airport station is spelled "Koeln/Bonn" with a slash
# in the DWD list, verified 2026-11-24; id 02667, 1957..2026)
BY_NAME = {
    "Koeln-Bonn": "Köln/Bonn",
    "Stuttgart": "Stuttgart-Echterdingen",
    "Duesseldorf": "Duesseldorf",
    "Ruhr-Essen": "Essen-Bredeney",
    "Hannover": "Hannover",
    "Nuernberg": "Nuernberg",
    "Leipzig": "Leipzig/Halle",
    "Dresden": "Dresden-Klotzsche",
    "Bremen": "Bremen",
}


def get(url, timeout=300):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def norm_name(s):
    s = s.lower()
    for a, b in (("ä", "ae"), ("ö", "oe"), ("ü", "ue"), ("ß", "ss")):
        s = s.replace(a, b)
    return s


def parse_station_list(raw):
    # Fixed-width layout (verified against the live file 2026-11-24):
    # id, von, bis, hoehe, geoBreite, geoLaenge, name, Bundesland, Abgabe.
    text = raw.decode("latin-1")
    stations = {}
    pat = re.compile(r"^(\d{5})\s+(\d{8})\s+(\d{8})\s+(-?\d+)\s+"
                     r"(-?\d+\.\d+)\s+(-?\d+\.\d+)\s+(.+?)\s{2,}")
    for line in text.splitlines():
        m = pat.match(line)
        if m:
            sid, von, bis = m.group(1), m.group(2), m.group(3)
            stations[sid] = {"name": m.group(7).strip(), "von": von, "bis": bis}
    return stations


def main():
    os.makedirs(RAW, exist_ok=True)
    list_path = os.path.join(RAW, "KL_Tageswerte_Beschreibung_Stationen.txt")
    # Verified at build time (2026-11-24): the list 404s at the bare kl/
    # path in the findings; it is served under historical/ (and recent/).
    raw_list = get(TREE + "historical/KL_Tageswerte_Beschreibung_Stationen.txt")
    if raw_list[:200].lstrip().startswith(b"<") or len(raw_list) < 100000:
        raise SystemExit(f"station list download looks wrong: {len(raw_list)} bytes")
    with open(list_path, "wb") as fh:
        fh.write(raw_list)
    stations = parse_station_list(raw_list)
    print(f"station list: {len(stations)} stations parsed", flush=True)

    chosen = {}  # id -> label
    for sid, label in SEED_BY_ID.items():
        if sid in stations:
            chosen[sid] = label
            print(f"PANEL seed {sid} {stations[sid]['name']} "
                  f"{stations[sid]['von']}..{stations[sid]['bis']} ({label})", flush=True)
        else:
            print(f"PANEL MISS seed {sid} ({label}) not in station list", flush=True)
    for label, needle in BY_NAME.items():
        ndl = norm_name(needle)
        cands = [(sid, s) for sid, s in stations.items()
                 if ndl in norm_name(s["name"])
                 and s["von"] <= "20110101" and s["bis"] >= "20260101"]
        if not cands:
            cands = [(sid, s) for sid, s in stations.items()
                     if ndl in norm_name(s["name"])]
        if cands:
            # prefer an exact name match (e.g. "Nuernberg" 03668 over
            # "Nuernberg-Netzstall" 03667), then the lowest station id
            sid, s = sorted(cands, key=lambda kv: (
                norm_name(kv[1]["name"]) != ndl, kv[0]))[0]
            chosen[sid] = label
            print(f"PANEL name {sid} {s['name']} {s['von']}..{s['bis']} ({label})", flush=True)
        else:
            print(f"PANEL MISS name '{needle}' ({label}) no match", flush=True)

    # Historical directory listing: one fetch, regex out the zip names.
    print("fetching historical directory listing...", flush=True)
    listing = get(TREE + "historical/", timeout=600).decode("latin-1", "replace")
    hist_files = sorted(set(re.findall(r"tageswerte_KL_(\d{5})_\d{8}_\d{8}_hist\.zip", listing)))
    by_station = {}
    for fname in re.findall(r"(tageswerte_KL_\d{5}_\d{8}_\d{8}_hist\.zip)", listing):
        by_station.setdefault(fname.split("_")[2], []).append(fname)
    print(f"listing: {len(hist_files)} station ids with hist zips", flush=True)

    failures = []
    for sid, label in sorted(chosen.items()):
        for fname in sorted(set(by_station.get(sid, []))):
            dest = os.path.join(RAW, fname)
            if os.path.exists(dest) and os.path.getsize(dest) > 1000:
                print(f"SKIP {fname}", flush=True)
                continue
            for attempt in range(1, 4):
                try:
                    data = get(TREE + "historical/" + fname)
                    with open(dest, "wb") as fh:
                        fh.write(data)
                    print(f"OK {fname}: {len(data)} bytes ({label})", flush=True)
                    break
                except Exception as exc:
                    print(f"RETRY {fname} attempt {attempt}: {exc}", flush=True)
                    time.sleep(5 * attempt)
            else:
                failures.append(fname)
        # recent file (rolling ~500 days, fixed name)
        fname = f"tageswerte_KL_{sid}_akt.zip"
        dest = os.path.join(RAW, fname)
        try:
            data = get(TREE + "recent/" + fname)
            with open(dest, "wb") as fh:
                fh.write(data)
            print(f"OK {fname}: {len(data)} bytes ({label})", flush=True)
        except Exception as exc:
            print(f"FAIL {fname}: {exc}", flush=True)
            failures.append(fname)
        time.sleep(0.5)

    print("DWD DONE" + (f" failures={failures}" if failures else ""), flush=True)


if __name__ == "__main__":
    main()
