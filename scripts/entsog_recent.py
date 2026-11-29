#!/usr/bin/env python3
"""ENTSOG Transparency Platform recent-flow collector for Actions.

Pulls the recent zone-aggregate windows for the five hub countries
(DE, IT, NL, FR, AT) and for the UK, and uploads every response
straight to the Backblaze B2 vault at
gas-storage/raw/entsog/flows/<CC>/<key>/<from>_<to>.json, mirroring
the local raw layout the site refresh reads.

Grammar mirrors collect_entsog.py and collect_entsog_uk.py exactly:
pointDirection = bzKey + operatorKey + directionKey +
adjacentSystemsKey (no country prefix); mandatory params
pointDirection, from, to, indicator, periodType=day; timeZone=CET;
limit=-1; indicators Physical Flow, Nomination/Renomination and
Allocation in one request. No API key. The "recent" task set is the
local collectors' recent phase: the current calendar month plus the
two before it, newest first. The local collectors keep state and
skip finished older months; a runner has no state, so every recent
window is refetched, which is also what catches ENTSOG's revisions
(each record carries lastUpdateDateTime). HTTP 404 and "No result
found" message bodies are completed empties, saved like the local
collectors save them; only a fetch that errors after its retries
fails the run.

The pointDirection keys are a snapshot of the banked
aggregateInterconnections inventory, in entsog_keys.py (KEYS_MAIN
from collect_entsog.load_keys, KEYS_UK from
collect_entsog_uk.load_keys, which keeps the GB zone and the UK-IUK
zone). At 211 keys and 3 windows this run makes about 630 requests;
ENTSOG caps one query at 60 s of server time, so the job needs the
long timeout set in the workflow.

Upload discipline mirrors vault_gas.py: the SHA-256 of the exact
bytes uploaded is stored as object metadata (x-amz-meta-sha256) and
verified by HEAD after upload. A run receipt is written to
gas-storage/offvm-runs/entsog/<UTC date>.json in the same bucket.

Environment: B2_KEY_ID, B2_APP_KEY; B2_ENDPOINT, B2_REGION and
B2_BUCKET default to the publish relay's values. No GIE key: ENTSOG
is keyless.
"""
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from entsog_keys import KEYS_MAIN, KEYS_UK  # noqa: E402

API = "https://transparency.entsog.eu/api/v1/aggregatedData.json"
INDICATORS = ["Physical Flow", "Nomination/Renomination", "Allocation"]
INDICATOR_PARAM = ",".join(INDICATORS)
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
BUCKET = os.environ.get("B2_BUCKET", "kilambi-research")
VAULT_PREFIX = "gas-storage/raw/entsog/flows"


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
    """Calendar-month (from, to) pairs covering [first, last],
    newest first. Copied from the local collectors."""
    out = []
    cur = date(first.year, first.month, 1)
    while cur <= last:
        nxt = date(cur.year + (cur.month == 12), cur.month % 12 + 1, 1)
        out.append((cur.isoformat(),
                    min(nxt - timedelta(days=1), last).isoformat()))
        cur = nxt
    out.reverse()
    return out


def recent_windows():
    """The local collectors' recent phase: current month plus the
    two before it, newest first (build_tasks in collect_entsog.py)."""
    today = date.today()
    total = today.year * 12 + (today.month - 1) - 2
    recent_start = date(total // 12, total % 12 + 1, 1)
    return month_windows(recent_start, today)


def fetch(point_direction: str, date_from: str, date_to: str):
    """One aggregatedData request. Returns (kind, payload): kind
    'data' with the decoded body, 'empty' for a completed no-data
    answer (message body or HTTP 404), 'error' with the last error
    text. Copied from collect_entsog.py."""
    query = urllib.parse.urlencode({
        "pointDirection": point_direction,
        "from": date_from, "to": date_to,
        "indicator": INDICATOR_PARAM,
        "periodType": "day", "timeZone": "CET", "limit": -1,
    })
    url = f"{API}?{query}"
    last_err = None
    for attempt in range(4):
        try:
            req = urllib.request.Request(url)
            req.add_header("User-Agent", UA)
            req.add_header("Accept", "application/json")
            with urllib.request.urlopen(req, timeout=150) as resp:
                body = json.load(resp)
            if isinstance(body, dict) and "aggregatedData" in body:
                return "data", body
            if isinstance(body, dict) and body.get("message"):
                return "empty", body
            return "empty", body
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return "empty", {"message": "HTTP 404"}
            last_err = f"HTTP {exc.code}"
            if exc.code < 500:
                break
        except Exception as exc:  # noqa: BLE001
            last_err = f"{type(exc).__name__}: {str(exc)[:140]}"
        time.sleep((10, 30, 90, 180)[attempt])
    return "error", last_err


def summarise(body):
    rows = body.get("aggregatedData", []) if isinstance(body, dict) else []
    return len(rows)


def main() -> int:
    started = now_iso()
    s3 = s3_client()
    wins = recent_windows()
    files = []
    failures = []
    scopes = (("main", KEYS_MAIN), ("uk", KEYS_UK))
    total_tasks = sum(len(k) for _, k in scopes) * len(wins)
    print(f"ENTSOG recent: keys={total_tasks // len(wins)} "
          f"windows={len(wins)} tasks={total_tasks}", flush=True)
    for scope, keys in scopes:
        for date_from, date_to in wins:
            for country, point_direction in keys:
                kind, payload = fetch(point_direction, date_from, date_to)
                tid = f"{point_direction}|{date_from}_{date_to}"
                if kind == "error":
                    failures.append(
                        {"scope": scope, "country": country,
                         "pointDirection": point_direction,
                         "from": date_from, "to": date_to,
                         "error": payload})
                    print(f"FAILED {tid} {payload}", flush=True)
                    continue
                data = json.dumps(payload).encode()
                safe = point_direction.replace(" ", "_").replace("/", "_")
                vkey = (f"{VAULT_PREFIX}/{country}/{safe}/"
                        f"{date_from}_{date_to}.json")
                try:
                    digest = put_verified(s3, vkey, data)
                    files.append({"key": vkey, "bytes": len(data),
                                  "sha256": digest, "scope": scope,
                                  "rows": summarise(payload)})
                    print(f"OK {tid} rows={summarise(payload)}",
                          flush=True)
                except Exception as exc:  # noqa: BLE001
                    failures.append(
                        {"scope": scope, "country": country,
                         "pointDirection": point_direction,
                         "from": date_from, "to": date_to,
                         "error": str(exc)[:200]})
                    print(f"FAILED upload {tid} {exc}", flush=True)
                time.sleep(0.8)
    try:
        write_receipt(s3, "entsog", started, files, failures)
    except Exception as exc:  # noqa: BLE001
        print(f"FAILED receipt write: {exc}", flush=True)
        return 1
    print(f"ALL DONE platform=entsog files={len(files)} "
          f"failures={len(failures)}", flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
