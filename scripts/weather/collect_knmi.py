#!/usr/bin/env python3
"""KNMI legacy daggegevens collector (Netherlands primary source).

Route proven end to end in WEATHER-FINDINGS.md section 9: one POST per
calendar year to https://www.daggegevens.knmi.nl/klimatologie/daggegevens,
no key. Elements TG (daily mean), TX, TN in tenths of a degree C.

Panel: 240 Schiphol (Amsterdam), 260 De Bilt (Utrecht), 344 Rotterdam,
370 Eindhoven, 280 Eelde (Groningen), 290 Twente (Enschede), 380 Maastricht,
270 Leeuwarden. Weights live in build_weather_series.py.

Raw output: data/raw/weather/knmi/knmi_<year>.json (one file per year).
Resumable: a year file that exists and parses as a non-empty JSON list is
skipped.
"""
import json
import os
import time
import urllib.request

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW = os.path.join(BASE, "data", "raw", "weather", "knmi")
URL = "https://www.daggegevens.knmi.nl/klimatologie/daggegevens"
STNS = "240:260:344:370:280:290:380:270"
VARS = "TG:TX:TN"
YEARS = range(2011, 2027)


def fetch_year(year):
    out = os.path.join(RAW, f"knmi_{year}.json")
    if os.path.exists(out) and os.path.getsize(out) > 100:
        try:
            rows = json.load(open(out))
            if isinstance(rows, list) and rows:
                print(f"SKIP {year}: {len(rows)} rows already banked", flush=True)
                return True
        except Exception:
            pass
    body = (f"stns={STNS}&vars={VARS}&start={year}0101&end={year}1231&fmt=json").encode()
    for attempt in range(1, 5):
        try:
            req = urllib.request.Request(URL, data=body, method="POST")
            req.add_header("User-Agent", "Mozilla/5.0 (gas-storage weather collector)")
            with urllib.request.urlopen(req, timeout=180) as resp:
                raw = resp.read()
            rows = json.loads(raw)
            if not isinstance(rows, list) or not rows:
                raise ValueError(f"unexpected payload: {raw[:120]!r}")
            with open(out, "wb") as fh:
                fh.write(raw)
            print(f"OK {year}: {len(rows)} rows, {len(raw)} bytes", flush=True)
            return True
        except Exception as exc:
            print(f"RETRY {year} attempt {attempt}: {exc}", flush=True)
            time.sleep(5 * attempt)
    print(f"DEAD {year}: all attempts failed", flush=True)
    return False


def main():
    os.makedirs(RAW, exist_ok=True)
    ok = True
    for year in YEARS:
        if not fetch_year(year):
            ok = False
        time.sleep(1)
    print("KNMI DONE" if ok else "KNMI DONE WITH FAILURES", flush=True)


if __name__ == "__main__":
    main()
