#!/usr/bin/env python3
"""National Gas (GB TSO) recent collector for GitHub Actions.

Pulls the GB gas items the UK hub needs for the windows overlapping
the last 45 days (the local collector's --recent mode) and uploads
every window straight to the Backblaze B2 vault at
gas-storage/raw/natgas/GB/<from>_<to>.json, the same key vault_gas.py
uses for the local bank.

Grammar mirrors collect_natgas.py exactly: POST to
https://api.nationalgas.com/operationaldata/v1/publications/gasday
with fromDate, toDate, publicationIds and latestValue "Y"; the same
20 catalogue ids in the same order; each window fetched in groups of
5 ids (the all-ids response was cut mid-stream by the VM egress) and
merged into the one list shape a single call returns; gzip encoding
requested and handled explicitly; group fetches retry 4 times with
the same backoff, and the whole window retries 4 times on top. The
API is free and keyless. Recent windows are always re-pulled because
stock values revise and demand actuals publish about two weeks late.

Upload discipline mirrors vault_gas.py: the SHA-256 of the exact
bytes uploaded is stored as object metadata (x-amz-meta-sha256) and
verified by HEAD after upload. A run receipt is written to
gas-storage/offvm-runs/natgas/<UTC date>.json in the same bucket.

Environment: B2_KEY_ID, B2_APP_KEY; B2_ENDPOINT, B2_REGION and
B2_BUCKET default to the publish relay's values.
"""
import gzip
import hashlib
import json
import os
import sys
import time
import urllib.request
from datetime import date, datetime, timedelta, timezone

API = "https://api.nationalgas.com/operationaldata/v1/publications/gasday"
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# Catalogue ids, copied from collect_natgas.py (API Data Item List
# v2.3.7): the 8 aggregate items, then the 12 per-site opening stocks.
AGGREGATE_IDS = [
    "PUBOBJ330", "PUBOBJ333", "PUBOBJ336",
    "PUBOB4423", "PUBOB4424",
    "PUBOB4422", "PUBOBJ1030", "PUBOB637",
]
SITE_IDS = {
    "PUBOBJ2361": "Humbly Grove",
    "PUBOBJ2362": "Hornsea",
    "PUBOBJ2363": "Isle of Grain",
    "PUBOBJ2364": "Rough",
    "PUBOBJ2365": "Hatfield Moor",
    "PUBOBJ2366": "Holehouse Farm",
    "PUBOBJ2367": "Aldbrough",
    "PUBOBJ2368": "Holford",
    "PUBOBJ2369": "Hill Top",
    "PUBOBJ2370": "Stublach",
    "PUBOBJ2371": "South Hook",
    "PUBOBJ2372": "Dragon",
}
ALL_IDS = AGGREGATE_IDS + sorted(SITE_IDS)

BUCKET = os.environ.get("B2_BUCKET", "kilambi-research")
VAULT_PREFIX = "gas-storage/raw/natgas/GB"
RECENT_DAYS = 45        # the local --recent mode's window span


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def s3_client():
    import boto3
    from botocore.config import Config
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get(
            "B2_ENDPOINT", "https://s3.us-east-005.backblazeb2.com"),
        region_name=os.environ.get("B2_REGION", "us-east-005"),
        aws_access_key_id=os.environ["B2_KEY_ID"],
        aws_secret_access_key=os.environ["B2_APP_KEY"],
        config=Config(signature_version="s3v4",
                      retries={"max_attempts": 1, "mode": "standard"}))


def put_verified(s3, key: str, data: bytes) -> str:
    """Upload data at key with its SHA-256 as object metadata, then
    HEAD-verify size and stored hash, as vault_gas.py does. Returns
    the hex digest. Retries the whole upload up to 3 times."""
    digest = hashlib.sha256(data).hexdigest()
    last = None
    for attempt in range(3):
        try:
            s3.put_object(Bucket=BUCKET, Key=key, Body=data,
                          ContentType="application/json",
                          Metadata={"sha256": digest})
            head = s3.head_object(Bucket=BUCKET, Key=key)
            if int(head["ContentLength"]) != len(data):
                raise RuntimeError(
                    f"HEAD size {head['ContentLength']} != {len(data)}")
            got = (head.get("Metadata") or {}).get("sha256")
            if got is not None and got.lower() != digest:
                raise RuntimeError("HEAD sha256 metadata mismatch")
            return digest
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"upload failed for {key}: {last}")


def write_receipt(s3, platform: str, started: str, files: list,
                  failures: list) -> None:
    receipt = {"platform": platform, "run_started": started,
               "run_finished": now_iso(), "bucket": BUCKET,
               "files": files, "failures": failures}
    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    key = f"gas-storage/offvm-runs/{platform}/{day}.json"
    data = json.dumps(receipt, indent=1).encode()
    put_verified(s3, key, data)
    print(f"RECEIPT {key}", flush=True)


def month_windows(first, last):
    """Calendar-month (from, to) pairs covering [first, last].
    Copied from collect_natgas.py."""
    out = []
    cur = date(first.year, first.month, 1)
    while cur <= last:
        nxt = date(cur.year + (cur.month == 12), cur.month % 12 + 1, 1)
        out.append((cur.isoformat(),
                    min(nxt - timedelta(days=1), last).isoformat()))
        cur = nxt
    return out


def fetch_ids(date_from, date_to, ids):
    """One call for a list of publication ids. Copied from
    collect_natgas.py: gzip is requested and handled explicitly,
    because uncompressed responses were cut mid-stream."""
    payload = {"fromDate": date_from, "toDate": date_to,
               "publicationIds": ids, "latestValue": "Y"}
    data = json.dumps(payload).encode()
    req = urllib.request.Request(API, data=data, method="POST")
    req.add_header("User-Agent", UA)
    req.add_header("Content-Type", "application/json")
    req.add_header("Accept", "application/json")
    req.add_header("Accept-Encoding", "gzip")
    with urllib.request.urlopen(req, timeout=180) as resp:
        raw = resp.read()
        if resp.headers.get("Content-Encoding") == "gzip":
            raw = gzip.decompress(raw)
    return json.loads(raw)


def fetch_group(date_from, date_to, ids, attempts=4):
    last = None
    for attempt in range(attempts):
        try:
            return fetch_ids(date_from, date_to, ids)
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep((5, 15, 45, 90)[min(attempt, 3)])
    raise last


def fetch(date_from, date_to):
    """One window, fetched in groups of 5 publication ids and merged
    into the same list shape a single call returns. Copied from
    collect_natgas.py."""
    body = []
    for i in range(0, len(ALL_IDS), 5):
        part = fetch_group(date_from, date_to, ALL_IDS[i:i + 5])
        if isinstance(part, list):
            body.extend(part)
        time.sleep(1.0)
    return body


def summarise(body):
    """publicationId -> row count, for a decoded gasday response."""
    counts = {}
    if isinstance(body, list):
        for pub in body:
            pid = pub.get("publicationId")
            if pid:
                counts[pid] = len(pub.get("publications") or [])
    return counts


def main() -> int:
    started = now_iso()
    s3 = s3_client()
    today = date.today()
    wins = month_windows(today - timedelta(days=RECENT_DAYS), today)
    files = []
    failures = []
    print(f"NATGAS recent windows={len(wins)} ids={len(ALL_IDS)}",
          flush=True)
    for date_from, date_to in wins:
        wid = f"{date_from}_{date_to}"
        body = None
        last_err = None
        for attempt in range(4):
            try:
                body = fetch(date_from, date_to)
                break
            except Exception as exc:  # noqa: BLE001
                last_err = f"{type(exc).__name__}: {str(exc)[:160]}"
                time.sleep((5, 15, 45, 90)[attempt])
        if body is None:
            failures.append({"window": wid, "error": last_err})
            print(f"FAILED {wid} {last_err}", flush=True)
            continue
        data = json.dumps(body).encode()
        vkey = f"{VAULT_PREFIX}/{wid}.json"
        counts = summarise(body)
        try:
            digest = put_verified(s3, vkey, data)
            files.append({"key": vkey, "bytes": len(data),
                          "sha256": digest,
                          "rows": sum(counts.values())})
            print(f"OK {wid} rows={sum(counts.values())}", flush=True)
        except Exception as exc:  # noqa: BLE001
            failures.append({"window": wid, "error": str(exc)[:200]})
            print(f"FAILED upload {wid} {exc}", flush=True)
        time.sleep(0.5)
    try:
        write_receipt(s3, "natgas", started, files, failures)
    except Exception as exc:  # noqa: BLE001
        print(f"FAILED receipt write: {exc}", flush=True)
        return 1
    print(f"ALL DONE platform=natgas files={len(files)} "
          f"failures={len(failures)}", flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
