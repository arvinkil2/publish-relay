#!/usr/bin/env python3
"""Build the weather panel from banked raw files.

Inputs (data/raw/weather/<source>/), produced by the collect_*.py scripts:
  dwd         tageswerte_KL_<id>_*.zip (hist + recent), station list txt
  knmi        knmi_<year>.json (TG/TX/TN in tenths of a degree C)
  meteofrance Q_<dept>_{previous,latest}-*_RR-T-Vent.csv.gz
  geosphere   <station_id>_<year>.csv (t/tmax/tmin), metadata json
  ghcn        <STATION_ID>.csv (long format), ghcnd-stations/inventory txt

Daily mean definitions, per WEATHER-FINDINGS.md section 10:
  DE: DWD TMK (true daily mean). NL: KNMI TG. FR: Meteo-France TM, else
  (TN+TX)/2. AT: GeoSphere t (= (tmax+tmin)/2). IT: GHCN (TMAX+TMIN)/2
  (TAVG where a station reports it directly).

National series: population-weighted mean over the panel, weights
renormalised each day over the stations that reported. If reporting
stations cover < 60% of total panel weight, the day is flagged
low_coverage and no national value is emitted (never computed from a
thin panel, never filled).

HDD (Eurostat formula, as specified for this project):
  HDD = 18 - Tm on days with Tm <= 15 degC, else 0,
computed on the national population-weighted Tm.

Outputs (data/):
  weather_station_daily.csv   one row per station-day
  weather_national_daily.csv  country, date, tmean_pw_c, hdd, coverage
  weather_station_audit.csv   per-station missing-day audit from 2011-01-01
"""
import csv
import gzip
import io
import json
import os
import re
import sys
import unicodedata
import zipfile
from datetime import date, timedelta

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW = os.path.join(BASE, "data", "raw", "weather")
OUT = os.path.join(BASE, "data")
START = date(2011, 1, 1)
MIN_COVERAGE = 0.60

# ---------------------------------------------------------------- panels
# Weights are approximate metro-population figures (millions), used only
# as weighting factors; sources: standard metro population estimates.
DWD_SEED = {  # station id -> (city, weight)
    "00403": ("Berlin", 6.1),
    "01975": ("Hamburg", 5.4),
    "01420": ("Frankfurt", 5.8),
    "03379": ("Muenchen", 2.9),
}
DWD_BY_NAME = {  # station-name needle -> (city, weight)
    "Köln/Bonn": ("Koeln", 2.9),
    "Stuttgart-Echterdingen": ("Stuttgart", 2.8),
    "Duesseldorf": ("Duesseldorf", 1.5),
    "Essen-Bredeney": ("Ruhr-Essen", 5.1),
    "Hannover": ("Hannover", 1.2),
    "Nuernberg": ("Nuernberg", 1.3),
    "Leipzig/Halle": ("Leipzig", 1.1),
    "Dresden-Klotzsche": ("Dresden", 0.9),
    "Bremen": ("Bremen", 1.3),
}
KNMI_PANEL = {  # station code -> (city, weight)
    240: ("Amsterdam-Schiphol", 2.5),
    260: ("Utrecht-De Bilt", 1.4),
    344: ("Rotterdam", 1.9),
    370: ("Eindhoven", 1.1),
    280: ("Groningen-Eelde", 0.6),
    290: ("Twente-Enschede", 0.4),
    380: ("Maastricht", 0.4),
    270: ("Leeuwarden", 0.25),
}
MF_PANEL = {  # dept -> (NOM_USUEL needle, city, weight)
    "75": ("PARIS-MONTSOURIS", "Paris", 11.2),
    "69": ("LYON-BRON", "Lyon", 2.3),
    "59": ("LILLE-LESQUIN", "Lille", 1.5),
    "13": ("MARIGNANE", "Marseille", 1.9),
    "31": ("TOULOUSE-BLAGNAC", "Toulouse", 1.4),
    "33": ("BORDEAUX", "Bordeaux", 1.6),
    "44": ("NANTES", "Nantes", 1.0),
    "67": ("STRASBOURG", "Strasbourg", 0.85),
    "06": ("NICE", "Nice", 1.05),
    "34": ("MONTPELLIER", "Montpellier", 0.8),
}
GEO_PANEL = {  # label -> (name needles in preference order, weight)
    "Wien": (["wien-hohe warte", "wien/hohe warte"], 2.9),
    "Graz": (["graz-universitaet", "graz-universität"], 0.6),
    "Linz": (["linz-stadt", "linz/stadt"], 0.4),
    "Salzburg": (["salzburg-flughafen", "salzburg"], 0.35),
    "Innsbruck": (["innsbruck-flugplatz", "innsbruck-univ", "innsbruck"], 0.3),
    "Klagenfurt": (["klagenfurt-flughafen", "klagenfurt"], 0.25),
}
GHCN_ITALY = {  # station id -> (city label, weight); assignment evidence
    # and proxy distances are documented in collect_ghcn.py / WEATHER-STATUS.md
    "IT000016239": ("Roma", 4.3),
    "ITM00016064": ("Milano (proxy Cameri)", 5.2),
    "ITM00016061": ("Torino", 1.7),
    "ITM00016253": ("Napoli (proxy Grazzanise)", 3.1),
    "ITM00016148": ("Bologna (proxy Cervia)", 0.8),
    "ITM00016158": ("Firenze (proxy Pisa)", 1.0),
    "ITM00016098": ("Venezia (proxy Istrana)", 0.6),
    "ITM00016153": ("Genova (proxy Cape Mele)", 0.85),
    "ITM00016429": ("Palermo (proxy Trapani)", 1.0),
    "ITM00016325": ("Bari (proxy Marina di Ginosa)", 0.65),
}
GHCN_GB = {  # station id -> (city label, weight); weights are the ONS
    # regional populations (millions, rounded) of the regions each station
    # represents; assignment evidence in collect_ghcn.py (UK hub build,
    # 2026-11-25). Panel total 60.0 of GB's ~65.9m (Northern Ireland is a
    # separate ENTSOG zone and is not in the GB panel).
    "UKE00156888": ("Woburn (London and the East)", 13.0),
    "UKE00156880": ("St Catherine's Point (South)", 12.0),
    "UKE00156876": ("Sutton Bonington (Midlands)", 11.0),
    "UKE00156840": ("Carlisle (North)", 10.0),
    "UKE00156868": ("Morecambe (Yorkshire proxy)", 5.5),
    "UKE00156860": ("Lossiemouth (Scotland)", 5.5),
    "UKE00105866": ("Aberporth (Wales)", 3.0),
}
GHCN_CHECK = {  # (prefix, pattern) -> country tag for cross-check rows
    ("GM", "BERLIN"): "DE",
    ("NL", "DE BILT"): "NL",
    ("FR", "PARIS"): "FR",
    ("AU", "WIEN"): "AT",
}


def norm(s):
    return "".join(c for c in unicodedata.normalize("NFKD", s or "")
                   if not unicodedata.combining(c)).upper()


def fnum(x):
    if x is None:
        return None
    x = str(x).strip().replace(",", ".")
    if x in ("", "-999", "-999.0", "nan", "NaN"):
        return None
    try:
        v = float(x)
    except ValueError:
        return None
    return None if v <= -900 else v


# ---------------------------------------------------------------- parsers
def parse_dwd(panel):
    rawdir = os.path.join(RAW, "dwd")
    records = {}  # sid -> {date: (tmean, tmax, tmin)}
    names = {}
    listfile = os.path.join(rawdir, "KL_Tageswerte_Beschreibung_Stationen.txt")
    if os.path.exists(listfile):
        text = open(listfile, encoding="latin-1").read()
        stations = {}
        pat = re.compile(r"^(\d{5})\s+(\d{8})\s+(\d{8})\s+(-?\d+)\s+"
                         r"(-?\d+\.\d+)\s+(-?\d+\.\d+)\s+(.+?)\s{2,}")
        for line in text.splitlines():
            m = pat.match(line)
            if m:
                stations[m.group(1)] = {"name": m.group(7).strip(),
                                        "von": m.group(2), "bis": m.group(3)}
        def nname(s):
            s = s.lower()
            for a, b in (("ä", "ae"), ("ö", "oe"), ("ü", "ue"), ("ß", "ss")):
                s = s.replace(a, b)
            return s
        for sid, (city, w) in DWD_SEED.items():
            if sid in stations:
                panel[("DE", "dwd", sid)] = (stations[sid]["name"], city, w)
                names[sid] = stations[sid]["name"]
        for needle, (city, w) in DWD_BY_NAME.items():
            ndl = nname(needle)
            cands = [(sid, s) for sid, s in stations.items()
                     if ndl in nname(s["name"])
                     and s["von"] <= "20110101" and s["bis"] >= "20260101"]
            if not cands:
                cands = [(sid, s) for sid, s in stations.items()
                         if ndl in nname(s["name"])]
            if cands:
                sid, s = sorted(cands, key=lambda kv: (
                    nname(kv[1]["name"]) != ndl, kv[0]))[0]
                panel[("DE", "dwd", sid)] = (s["name"], city, w)
                names[sid] = s["name"]
                print(f"DWD panel: {sid} {s['name']} -> {city} w={w}")
    zips = sorted(f for f in os.listdir(rawdir) if f.endswith(".zip")) \
        if os.path.isdir(rawdir) else []
    for zf in zips:
        m = re.search(r"_KL_(\d{5})_", zf)
        if not m or ("DE", "dwd", m.group(1)) not in panel:
            continue
        sid = m.group(1)
        is_recent = zf.endswith("_akt.zip")
        try:
            z = zipfile.ZipFile(os.path.join(rawdir, zf))
        except Exception as exc:
            print(f"DWD bad zip {zf}: {exc}")
            continue
        for name in z.namelist():
            if not name.startswith("produkt_"):
                continue
            rows = z.read(name).decode("latin-1").splitlines()
            if not rows:
                continue
            hdr = [h.strip() for h in rows[0].split(";")]
            idx = {h: i for i, h in enumerate(hdr)}
            for line in rows[1:]:
                parts = [p.strip() for p in line.split(";")]
                if len(parts) < len(hdr):
                    continue
                dstr = parts[idx["MESS_DATUM"]]
                try:
                    d = date(int(dstr[:4]), int(dstr[4:6]), int(dstr[6:8]))
                except Exception:
                    continue
                rec = (fnum(parts[idx["TMK"]]), fnum(parts[idx["TXK"]]),
                       fnum(parts[idx["TNK"]]))
                slot = records.setdefault(sid, {})
                # quality-controlled historical files override recent ones
                if d not in slot or not is_recent:
                    slot[d] = rec
    return {sid: v for sid, v in records.items()}


def parse_knmi(panel):
    rawdir = os.path.join(RAW, "knmi")
    records = {}
    for code, (city, w) in KNMI_PANEL.items():
        panel[("NL", "knmi", str(code))] = (city, city, w)
    if not os.path.isdir(rawdir):
        return records
    for fname in sorted(os.listdir(rawdir)):
        if not fname.endswith(".json"):
            continue
        try:
            rows = json.load(open(os.path.join(rawdir, fname)))
        except Exception as exc:
            print(f"KNMI bad file {fname}: {exc}")
            continue
        for r in rows:
            code = r.get("station_code")
            if code not in KNMI_PANEL:
                continue
            d = date.fromisoformat(str(r["date"])[:10])
            def t(key):
                v = r.get(key)
                return None if v is None else v / 10.0
            records.setdefault(str(code), {})[d] = (t("TG"), t("TX"), t("TN"))
    return records


def parse_meteofrance(panel):
    rawdir = os.path.join(RAW, "meteofrance")
    records = {}
    if not os.path.isdir(rawdir):
        return records
    files = sorted(f for f in os.listdir(rawdir)
                   if f.endswith(".csv.gz") and "RR-T-Vent" in f)
    # first pass: identify chosen NUM_POSTE per dept by NOM_USUEL
    chosen = {}  # dept -> (num_poste, nom_usuel, city, weight)
    by_dept = {}
    for f in files:
        by_dept.setdefault(f.split("_")[1], []).append(f)
    for dept, (needle, city, w) in MF_PANEL.items():
        found = {}
        for f in by_dept.get(dept, []):
            with gzip.open(os.path.join(rawdir, f), "rt", encoding="latin-1") as fh:
                rdr = csv.DictReader(fh, delimiter=";")
                for row in rdr:
                    key = (row.get("NUM_POSTE", ""), row.get("NOM_USUEL", ""))
                    if norm(needle) in norm(key[1]):
                        found[key] = found.get(key, 0) + 1
        if found:
            (num, nom), _cnt = sorted(found.items(), key=lambda kv: -kv[1])[0]
            chosen[dept] = (num, nom, city, w)
            panel[("FR", "meteofrance", num)] = (nom, city, w)
            print(f"MF panel dept {dept}: {num} {nom} -> {city} w={w}")
        else:
            print(f"MF panel MISS dept {dept}: no NOM_USUEL match for {needle}")
    for dept, (num, nom, city, w) in chosen.items():
        slot = records.setdefault(num, {})
        for f in by_dept.get(dept, []):
            with gzip.open(os.path.join(rawdir, f), "rt", encoding="latin-1") as fh:
                rdr = csv.DictReader(fh, delimiter=";")
                for row in rdr:
                    if row.get("NUM_POSTE") != num:
                        continue
                    dstr = (row.get("AAAAMMJJ") or "").strip()
                    if len(dstr) != 8:
                        continue
                    try:
                        d = date(int(dstr[:4]), int(dstr[4:6]), int(dstr[6:8]))
                    except Exception:
                        continue
                    tn, tx, tm = fnum(row.get("TN")), fnum(row.get("TX")), fnum(row.get("TM"))
                    if tm is None and tn is not None and tx is not None:
                        tm = (tn + tx) / 2.0
                    slot[d] = (tm, tx, tn)
    return records


def parse_geosphere(panel):
    rawdir = os.path.join(RAW, "geosphere")
    records = {}
    meta_path = os.path.join(rawdir, "klima-v1-1d_metadata.json")
    if not os.path.exists(meta_path):
        print("GEO: no metadata file; collector has not run")
        return records
    meta = json.load(open(meta_path))
    entries = []
    cands = []
    if isinstance(meta, dict):
        if isinstance(meta.get("stations"), list):
            cands = meta["stations"]
        elif isinstance(meta.get("features"), list):
            cands = [f.get("properties", {}) for f in meta["features"]]
    for s in cands:
        if isinstance(s, dict):
            sid = s.get("id") or s.get("station_id")
            if sid is not None:
                entries.append((str(sid), str(s.get("name", "")),
                                str(s.get("valid_from") or ""), str(s.get("valid_to") or "")))
    chosen = {}
    for city, (needles, w) in GEO_PANEL.items():
        best = None
        for pat in needles:
            matches = [e for e in entries if pat in e[1].lower()]
            covering = [m for m in matches
                        if (not m[2] or m[2] <= "2011") and (not m[3] or m[3] >= "2026")]
            pool = covering or matches
            if pool:
                # earliest valid_from first (long KLIMA series), then
                # smallest numeric id; must agree with collect_geosphere.py
                best = sorted(pool, key=lambda m: (
                    m[2] or "0000", int(m[0]) if m[0].isdigit() else 1 << 30))[0]
                break
        if best:
            chosen[best[0]] = (city, w, best[1])
            panel[("AT", "geosphere", best[0])] = (best[1], city, w)
            print(f"GEO panel: {best[0]} {best[1]} -> {city} w={w}")
        else:
            print(f"GEO panel MISS {city}")
    for fname in sorted(os.listdir(rawdir)):
        m = re.match(r"^(.+)_(\d{4})\.json$", fname)
        if not m or m.group(1) not in chosen:
            continue
        sid = m.group(1)
        slot = records.setdefault(sid, {})
        try:
            payload = json.load(open(os.path.join(rawdir, fname)))
        except Exception as exc:
            print(f"GEO bad file {fname}: {exc}")
            continue
        stamps = payload.get("timestamps", [])
        for feat in payload.get("features", []):
            params = (feat.get("properties", {}) or {}).get("parameters", {}) or {}
            def arr(k):
                v = (params.get(k) or {}).get("data")
                return v if isinstance(v, list) else []
            ta, xa, na = arr("t"), arr("tmax"), arr("tmin")
            for i, ts in enumerate(stamps):
                try:
                    d = date.fromisoformat(str(ts)[:10])
                except Exception:
                    continue
                def at(a):
                    if i < len(a) and a[i] is not None:
                        try:
                            return float(a[i])
                        except (TypeError, ValueError):
                            return None
                    return None
                tmv, txv, tnv = at(ta), at(xa), at(na)
                if tmv is None and txv is not None and tnv is not None:
                    # findings s.9 fallback: reported mean absent but both
                    # extremes present -> midpoint (e.g. Graz after 2023-06)
                    tmv = (txv + tnv) / 2.0
                slot[d] = (tmv, txv, tnv)
    return records


def _ghcn_pick(stations, inv, prefix, pattern):
    cands = [sid for sid, s in stations.items()
             if sid.startswith(prefix) and pattern in s["name"].upper()]
    scored = []
    for sid in cands:
        e = inv.get(sid, {})
        if "TMAX" in e and "TMIN" in e:
            first = max(e["TMAX"][0], e["TMIN"][0])
            last = min(e["TMAX"][1], e["TMIN"][1])
            scored.append((sid, first, last))
    scored.sort(key=lambda t: (0 if (t[1] <= 2011 and t[2] >= 2024) else 1, -t[2], t[1]))
    return scored


def parse_ghcn(panel):
    rawdir = os.path.join(RAW, "ghcn")
    records = {}
    spath = os.path.join(rawdir, "ghcnd-stations.txt")
    ipath = os.path.join(rawdir, "ghcnd-inventory.txt")
    if not (os.path.exists(spath) and os.path.exists(ipath)):
        print("GHCN: station/inventory files missing; collector has not run")
        return records
    stations = {}
    for line in open(spath, encoding="latin-1"):
        if len(line) >= 71:
            stations[line[0:11].strip()] = {"name": line[41:71].strip()}
    inv = {}
    for line in open(ipath, encoding="latin-1"):
        if len(line) >= 45:
            sid = line[0:11].strip()
            try:
                inv.setdefault(sid, {})[line[31:35].strip()] = \
                    (int(line[36:40]), int(line[41:45]))
            except ValueError:
                pass
    chosen = {}  # sid -> (country, city, weight or None)
    for sid, (city, w) in GHCN_ITALY.items():
        if sid in stations:
            chosen[sid] = ("IT", city, w)
            panel[("IT", "ghcn", sid)] = (stations[sid]["name"], city, w)
            print(f"GHCN panel: {sid} {stations[sid]['name']} -> {city} w={w}")
        else:
            print(f"GHCN panel MISS {city}: {sid} not in station index")
    for sid, (city, w) in GHCN_GB.items():
        if sid in stations:
            chosen[sid] = ("GB", city, w)
            panel[("GB", "ghcn", sid)] = (stations[sid]["name"], city, w)
            print(f"GHCN panel: {sid} {stations[sid]['name']} -> {city} w={w}")
        else:
            print(f"GHCN panel MISS {city}: {sid} not in station index")
    for (prefix, pattern), country in GHCN_CHECK.items():
        ranked = _ghcn_pick(stations, inv, prefix, pattern)
        if ranked:
            sid = ranked[0][0]
            chosen[sid] = (country, f"{pattern.title()} cross-check", None)
            panel[(country, "ghcn", sid)] = (stations[sid]["name"],
                                             f"{pattern.title()} cross-check", None)
            print(f"GHCN check: {sid} {stations[sid]['name']} for {country}")
    for sid in chosen:
        path = os.path.join(rawdir, f"{sid}.csv")
        if not os.path.exists(path):
            print(f"GHCN: {sid}.csv not downloaded yet")
            continue
        days = {}
        with open(path, encoding="utf-8", errors="replace") as fh:
            rdr = csv.DictReader(fh)
            for row in rdr:
                # NOAA access CSVs are WIDE format: one row per date with
                # TMAX/TMIN/TAVG columns in tenths of a degree C (values
                # may carry leading spaces). Verified live 2026-11-24.
                try:
                    d = date.fromisoformat((row.get("DATE") or "")[:10])
                except Exception:
                    continue
                e = {}
                for el in ("TMAX", "TMIN", "TAVG"):
                    rawv = (row.get(el) or "").strip()
                    if rawv:
                        try:
                            e[el] = float(rawv) / 10.0
                        except ValueError:
                            pass
                if e:
                    days[d] = e
        slot = records.setdefault(sid, {})
        for d, e in days.items():
            tm = e.get("TAVG")
            if tm is None and "TMAX" in e and "TMIN" in e:
                tm = (e["TMAX"] + e["TMIN"]) / 2.0
            slot[d] = (tm, e.get("TMAX"), e.get("TMIN"))
    return records


# ---------------------------------------------------------------- build
def longest_gap(valid_dates, start, end):
    best = cur = 0
    d = start
    vs = set(valid_dates)
    while d <= end:
        if d in vs:
            cur = 0
        else:
            cur += 1
            best = max(best, cur)
        d += timedelta(days=1)
    return best


def main():
    panel = {}   # (country, source, sid) -> (station_name, city, weight|None)
    series = {}  # (country, source, sid) -> {date: (tmean, tmax, tmin)}
    for src, fn in (("dwd", parse_dwd), ("knmi", parse_knmi),
                    ("meteofrance", parse_meteofrance),
                    ("geosphere", parse_geosphere), ("ghcn", parse_ghcn)):
        try:
            recs = fn(panel)
        except Exception as exc:
            print(f"BUILD ERROR in {src}: {exc}")
            recs = {}
        for sid, days in recs.items():
            for key in [k for k in panel if k[1] == src and k[2] == sid]:
                series[key] = days
    os.makedirs(OUT, exist_ok=True)

    # station tidy + audit
    station_rows, audit_rows = [], []
    by_country = {}  # country -> list of (weight, {date: tmean})
    for key in sorted(panel):
        country, source, sid = key
        name, city, weight = panel[key]
        days = series.get(key, {})
        valid = {d: v[0] for d, v in days.items() if v[0] is not None}
        for d in sorted(days):
            if d < START:
                continue  # tidy file covers the project window 2011+;
                # full history stays in the raw bank
            tm, tx, tn = days[d]
            station_rows.append([country, source, sid, name, city,
                                 "" if weight is None else weight, d.isoformat(),
                                 "" if tm is None else round(tm, 2),
                                 "" if tx is None else round(tx, 2),
                                 "" if tn is None else round(tn, 2)])
        if days:
            last = max(days)
            end = max(last, START)
            expected = (end - START).days + 1
            present = sum(1 for d in days if d >= START)
            n_valid = sum(1 for d in valid if d >= START)
            audit_rows.append([country, source, sid, name, city,
                               min(days).isoformat(), last.isoformat(), expected,
                               present, n_valid, expected - n_valid,
                               round(100.0 * (expected - n_valid) / expected, 2),
                               longest_gap([d for d in valid if d >= START], START, end)])
        else:
            audit_rows.append([country, source, sid, name, city, "", "", 0, 0, 0, 0, "", ""])
        if weight is not None:
            by_country.setdefault(country, []).append((weight, valid))

    with open(os.path.join(OUT, "weather_station_daily.csv"), "w", newline="") as fh:
        wtr = csv.writer(fh)
        wtr.writerow(["country", "source", "station_id", "station_name", "city",
                      "weight", "date", "tmean_c", "tmax_c", "tmin_c"])
        wtr.writerows(station_rows)
    with open(os.path.join(OUT, "weather_station_audit.csv"), "w", newline="") as fh:
        wtr = csv.writer(fh)
        wtr.writerow(["country", "source", "station_id", "station_name", "city",
                      "first_date", "last_date", "expected_days_from_2011",
                      "present_days", "valid_tmean_days", "missing_days",
                      "missing_pct", "longest_gap_days"])
        wtr.writerows(audit_rows)

    # national series
    nat_rows = []
    for country in sorted(by_country):
        members = by_country[country]
        total_w = sum(w for w, _ in members)
        all_dates = sorted({d for _, v in members for d in v if d >= START})
        if not all_dates:
            print(f"NATIONAL {country}: no data")
            continue
        d = START
        end = max(all_dates)
        n_ok = n_low = 0
        while d <= end:
            num = den = 0.0
            n_st = 0
            for w, v in members:
                if d in v:
                    num += w * v[d]
                    den += w
                    n_st += 1
            cov = den / total_w if total_w else 0.0
            if den and cov >= MIN_COVERAGE:
                tm = num / den
                hdd = round(18.0 - tm, 2) if tm <= 15.0 else 0.0
                nat_rows.append([country, d.isoformat(), round(tm, 2), hdd,
                                 n_st, round(cov, 3), "" if cov >= 0.999 else "partial"])
                n_ok += 1
            else:
                nat_rows.append([country, d.isoformat(), "", "", n_st,
                                 round(cov, 3), "low_coverage"])
                n_low += 1
            d += timedelta(days=1)
        print(f"NATIONAL {country}: {n_ok} days computed, {n_low} low_coverage, "
              f"span {START}..{end}, panel weight {total_w}")
    with open(os.path.join(OUT, "weather_national_daily.csv"), "w", newline="") as fh:
        wtr = csv.writer(fh)
        wtr.writerow(["country", "date", "tmean_pw_c", "hdd", "n_stations",
                      "weight_coverage", "flag"])
        wtr.writerows(nat_rows)
    print(f"BUILD DONE: {len(station_rows)} station-days, "
          f"{len(audit_rows)} stations audited, {len(nat_rows)} national rows")


if __name__ == "__main__":
    main()
