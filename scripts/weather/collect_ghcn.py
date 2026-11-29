#!/usr/bin/env python3
"""NOAA GHCN-Daily collector.

Italy PRIMARY source (no verified national route, WEATHER-FINDINGS.md
sections 2 and 8) and cross-check for DE/NL/FR/AT capitals.

Grammar:
  station index  https://www.ncei.noaa.gov/data/global-historical-climatology-network-daily/doc/ghcnd-stations.txt
  inventory      .../doc/ghcnd-inventory.txt
  per-station    .../access/<STATION_ID>.csv  (long format, values in
                 tenths of a degree C; TMAX/TMIN/TAVG elements)

Selection is mechanical and logged: for each target city, stations whose
name contains the city pattern AND whose inventory shows TMAX and TMIN
coverage starting <= 2011 and ending >= 2024 (prefer >= 2025, longest
span). No station is used without that inventory check, per the findings.

Raw output: data/raw/weather/ghcn/. Resumable.
"""
import os
import time
import urllib.request

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW = os.path.join(BASE, "data", "raw", "weather", "ghcn")
TREE = "https://www.ncei.noaa.gov/data/global-historical-climatology-network-daily/"
UA = {"User-Agent": "Mozilla/5.0 (gas-storage weather collector)"}

# Italy panel by station ID, assigned from the banked inventory evidence
# (2026-11-24): name matching alone fails for most Italian cities because
# the current (2011..2024+) GHCN stations are mostly NOT the city stations
# (Milano Linate, Bologna, Genova, Bari, Palermo have no current GHCN
# TMAX/TMIN station at all). Four cities have true city stations; six use
# the nearest current lowland station as a documented regional proxy.
# Every assigned ID was verified in ghcnd-inventory.txt to carry TMAX and
# TMIN covering 2011..2024+ before assignment, and is re-verified below.
ITALY_BY_ID = [
    ("Roma", "IT000016239"),                    # ROMA CIAMPINO, city
    ("Milano (proxy Cameri)", "ITM00016064"),   # CAMERI, ~57 km WNW
    ("Torino", "ITM00016061"),                  # TORINO/BRIC CROCE, city
    ("Napoli (proxy Grazzanise)", "ITM00016253"),  # GRAZZANISE airbase,
    # ~25 km NW of Naples, complete 1969..2025 series. The city station
    # ITW00034113 NAPLES was rejected after banking: only 673 valid days
    # since 2011 (88% missing, one 5,114-day gap) in its access file.
    ("Bologna (proxy Cervia)", "ITM00016148"),  # CERVIA, ~85 km ESE
    ("Firenze (proxy Pisa)", "ITM00016158"),    # PISA, ~70 km W
    ("Venezia (proxy Istrana)", "ITM00016098"),  # ISTRANA, ~30 km NW
    ("Genova (proxy Cape Mele)", "ITM00016153"),  # CAPE MELE, ~85 km W
    ("Palermo (proxy Trapani)", "ITM00016429"),  # TRAPANI BIRGI, ~85 km W
    ("Bari (proxy Marina di Ginosa)", "ITM00016325"),  # ~55 km SE
    # (ITM00016310 is CAPE PALINURO, a different station ~200 km away;
    # the ID was corrected against ghcnd-stations.txt on 2026-11-24)
]
# United Kingdom panel by station ID (UK hub build, 2026-11-25): the
# candidate stations named in UK-DATA-DISCOVERY.md, verified against the
# banked ghcnd-inventory.txt. The UKE00156xxx stations' TMAX/TMIN elements
# start 2012..2014 (not 2011), so this panel's coverage gate is first
# <= 2014; the weather fit needs winters from 2020/21 on, which all of
# them cover in full. Braemar (UKE00115807, 327 m upland) was a named
# candidate but is excluded: Lossiemouth covers Scotland at sea level and
# an upland station would bias the population-weighted mean cold.
# Aberporth (west Wales coast, TMAX/TMIN 1960..2026 in the banked
# inventory) is added so Wales is represented. Boscombe Down was a named
# candidate; the south is covered by St Catherine's Point.
UK_BY_ID = [
    ("Woburn (London and the East)", "UKE00156888"),
    ("St Catherine's Point (South)", "UKE00156880"),
    ("Sutton Bonington (Midlands)", "UKE00156876"),
    ("Carlisle (North)", "UKE00156840"),
    ("Morecambe (Yorkshire proxy)", "UKE00156868"),
    ("Lossiemouth (Scotland)", "UKE00156860"),
    ("Aberporth (Wales)", "UKE00105866"),
]
CROSSCHECK = [
    ("DE", "Berlin (GHCN check)", "GM", "BERLIN"),
    ("NL", "De Bilt (GHCN check)", "NL", "DE BILT"),
    ("FR", "Paris (GHCN check)", "FR", "PARIS"),
    ("AT", "Wien (GHCN check)", "AU", "WIEN"),
]


def get(url, timeout=600):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def parse_stations(text):
    stations = {}
    for line in text.splitlines():
        if len(line) < 71:
            continue
        sid = line[0:11].strip()
        try:
            lat = float(line[12:20]); lon = float(line[21:30])
        except ValueError:
            continue
        stations[sid] = {"name": line[41:71].strip(), "lat": lat, "lon": lon}
    return stations


def parse_inventory(text):
    inv = {}  # sid -> element -> (first, last)
    for line in text.splitlines():
        if len(line) < 45:
            continue
        sid = line[0:11].strip()
        elem = line[31:35].strip()
        try:
            first = int(line[36:40]); last = int(line[41:45])
        except ValueError:
            continue
        inv.setdefault(sid, {})[elem] = (first, last)
    return inv


def pick(cands, inv):
    """cands: list of sids. Return ranked list by inventory quality."""
    scored = []
    for sid in cands:
        e = inv.get(sid, {})
        tx = e.get("TMAX"); tn = e.get("TMIN")
        if not tx or not tn:
            continue
        first = max(tx[0], tn[0]); last = min(tx[1], tn[1])
        scored.append((sid, first, last))
    # prefer: covers 2011, latest end, earliest start
    scored.sort(key=lambda t: (0 if (t[1] <= 2011 and t[2] >= 2024) else 1,
                               -t[2], t[1]))
    return scored


def main():
    os.makedirs(RAW, exist_ok=True)
    # Verified at build time (2026-11-24): ghcnd-stations.txt is served at
    # doc/ on the data tree, but ghcnd-inventory.txt 404s there; the
    # inventory is served from the classic pub tree (36.4 MB, HTTP 200).
    index_urls = {
        "ghcnd-stations.txt": TREE + "doc/ghcnd-stations.txt",
        "ghcnd-inventory.txt":
            "https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd-inventory.txt",
    }
    for fname, url in index_urls.items():
        dest = os.path.join(RAW, fname)
        if os.path.exists(dest) and os.path.getsize(dest) > 100000:
            print(f"SKIP {fname} ({os.path.getsize(dest)} bytes)", flush=True)
            continue
        done = False
        for attempt in range(1, 4):
            try:
                data = get(url)
                with open(dest, "wb") as fh:
                    fh.write(data)
                print(f"OK {fname}: {len(data)} bytes", flush=True)
                done = True
                break
            except Exception as exc:
                print(f"RETRY {fname} attempt {attempt}: {exc}", flush=True)
                time.sleep(5 * attempt)
        if not done:
            raise SystemExit(f"FATAL: could not download {fname} from {url}")

    stations = parse_stations(open(os.path.join(RAW, "ghcnd-stations.txt"),
                                   encoding="latin-1").read())
    inv = parse_inventory(open(os.path.join(RAW, "ghcnd-inventory.txt"),
                               encoding="latin-1").read())
    print(f"stations parsed: {len(stations)}; inventory stations: {len(inv)}", flush=True)

    chosen = {}  # sid -> (panel, label)
    for panel_list, panel_code, max_first in (
            (ITALY_BY_ID, "IT", 2011), (UK_BY_ID, "GB", 2014)):
        for label, sid in panel_list:
            e = inv.get(sid, {})
            if sid in stations and "TMAX" in e and "TMIN" in e:
                first = max(e["TMAX"][0], e["TMIN"][0])
                last = min(e["TMAX"][1], e["TMIN"][1])
                print(f"PANEL {label}: {sid} {stations[sid]['name']} "
                      f"TMAX/TMIN window {first}..{last}", flush=True)
                if first <= max_first and last >= 2024:
                    chosen[sid] = (panel_code, label)
                else:
                    print(f"PANEL REJECT {label}: window does not cover "
                          f"{max_first}..2024+", flush=True)
            else:
                print(f"PANEL MISS {label}: {sid} absent or no TMAX/TMIN "
                      f"inventory", flush=True)
    for panel, label, prefix, pattern in CROSSCHECK:
        cands = [sid for sid, s in stations.items()
                 if sid.startswith(prefix) and pattern in s["name"].upper()]
        ranked = pick(cands, inv)
        for sid, first, last in ranked[:4]:
            print(f"CAND {label}: {sid} {stations[sid]['name']} "
                  f"TMAX/TMIN window {first}..{last}", flush=True)
        if ranked:
            sid = ranked[0][0]
            chosen[sid] = (panel, label)
            print(f"PANEL {label}: chose {sid} {stations[sid]['name']}", flush=True)
        else:
            print(f"PANEL MISS {label}: no station with TMAX+TMIN inventory", flush=True)

    failures = []
    for sid, (panel, label) in sorted(chosen.items()):
        dest = os.path.join(RAW, f"{sid}.csv")
        if os.path.exists(dest) and os.path.getsize(dest) > 10000:
            print(f"SKIP {sid}.csv ({label})", flush=True)
            continue
        done = False
        for attempt in range(1, 4):
            try:
                data = get(TREE + "access/" + f"{sid}.csv")
                with open(dest, "wb") as fh:
                    fh.write(data)
                print(f"OK {sid}.csv: {len(data)} bytes ({label})", flush=True)
                done = True
                break
            except Exception as exc:
                print(f"RETRY {sid} attempt {attempt}: {exc}", flush=True)
                time.sleep(5 * attempt)
        if not done:
            failures.append(sid)
    print("GHCN DONE" + (f" failures={failures}" if failures else ""), flush=True)


if __name__ == "__main__":
    main()
