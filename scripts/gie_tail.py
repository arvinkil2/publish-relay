#!/usr/bin/env python3
"""GIE tail collector for GitHub Actions: AGSI+ storage and ALSI LNG.

Fetches the recent tail for one platform (argv[1]: "agsi" or "alsi")
and uploads every window file straight to the Backblaze B2 vault at
gas-storage/raw/<platform>/<entity>/<from>_<to>.json, the same keys
vault_gas.py uses for the local bank. The historical backfill is
already banked; this keeps the tail current from a runner whose
network works, because the VM's egress drops these requests.

Grammar mirrors collect_agsi.py / collect_alsi.py exactly: same API
hosts, same entity query fragments, same browser user agent, the key
in the x-key header, redirects refused, and the response checked for
an error body (GIE answers a bad key with HTTP 200 and an error
body). The collectors document 30 days as the API maximum window, so
the tail span is fetched in windows of at most 30 days, each under
its own <from>_<to>.json name, exactly like the banked windows.

Tail span: from (today minus 2 days, the newest gas day AGSI is
expected to have published, minus 40 more days) to today. The span
overlaps the banked final window by weeks, which is deliberate: AGSI
revises recent gas days after first publication, and the refresh
loader keys rows by gas day in file name order, so the newer window
supersedes the older one for overlapping days.

Pacing is 1.2 s between requests (the ~60/minute per-key-and-IP limit
is shared between AGSI+ and ALSI), each window is retried up to 3
times, and the run exits non-zero listing the failed entities.

Upload discipline mirrors vault_gas.py: the SHA-256 of the exact
bytes uploaded is stored as object metadata (x-amz-meta-sha256) and
verified by HEAD after upload. A run receipt is written to
gas-storage/offvm-runs/<platform>/<UTC date>.json in the same bucket.

Environment: GIE_KEY, B2_KEY_ID, B2_APP_KEY; B2_ENDPOINT, B2_REGION
and B2_BUCKET default to the publish relay's values.
"""
import hashlib
import json
import os
import re
import sys
import time
import urllib.request
from datetime import date, datetime, timedelta, timezone

HOSTS = {"agsi": "agsi.gie.eu", "alsi": "alsi.gie.eu"}
UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# Entity label -> query string fragment, copied from collect_agsi.py.
ENTITIES_AGSI = {
    "EU": "type=eu",
    "DE": "type=&country=de", "IT": "type=&country=it",
    "NL": "type=&country=nl", "FR": "type=&country=fr",
    "AT": "type=&country=at", "ES": "type=&country=es",
    "PL": "type=&country=pl", "CZ": "type=&country=cz",
    "SK": "type=&country=sk", "HU": "type=&country=hu",
    "BE": "type=&country=be", "RO": "type=&country=ro",
    "HR": "type=&country=hr", "BG": "type=&country=bg",
    "DK": "type=&country=dk", "LV": "type=&country=lv",
    "PT": "type=&country=pt", "SE": "type=&country=se",
    "GB": "type=&country=gb", "UA": "type=&country=ua",
}

# Entity label -> query string fragment, copied from collect_alsi.py.
ENTITIES_ALSI = {
    "BE": "type=&country=be", "HR": "type=&country=hr",
    "FR": "type=&country=fr", "GR": "type=&country=gr",
    "IT": "type=&country=it", "LT": "type=&country=lt",
    "NL": "type=&country=nl", "PL": "type=&country=pl",
    "PT": "type=&country=pt", "ES": "type=&country=es",
    "GB": "type=&country=gb",
}

BUCKET = os.environ.get("B2_BUCKET", "kilambi-research")
VAULT_PREFIX = "gas-storage/raw"
TAIL_DAYS = 40          # days before the newest expected gas day
EXPECTED_LAG_DAYS = 2   # AGSI publishes a gas day about 2 days late
MAX_WINDOW_DAYS = 30    # API maximum window, per the local collectors


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise RuntimeError("redirect refused")


def _redact(text):
    return re.sub(r"\b[0-9a-f]{24,}\b", "<redacted>", str(text))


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


def fetch(host: str, query: str, date_from: str, date_to: str) -> dict:
    url = f"https://{host}/api?{query}&from={date_from}&to={date_to}&size=300"
    request = urllib.request.Request(url)
    request.add_header("User-Agent", UA)
    request.add_header("Accept", "application/json")
    request.add_header("x-key", os.environ["GIE_KEY"])
    with urllib.request.build_opener(NoRedirect()).open(
            request, timeout=60) as resp:
        return json.loads(resp.read().decode("utf-8"))


def tail_windows():
    """(from, to) windows of at most 30 days covering the tail span,
    oldest first, in the collectors' window grammar."""
    today = date.today()
    start = today - timedelta(days=EXPECTED_LAG_DAYS + TAIL_DAYS)
    out = []
    cur = start
    while cur <= today:
        end = min(cur + timedelta(days=MAX_WINDOW_DAYS - 1), today)
        out.append((cur.isoformat(), end.isoformat()))
        cur = end + timedelta(days=1)
    return out


def main(argv) -> int:
    if len(argv) != 1 or argv[0] not in HOSTS:
        print("usage: gie_tail.py {agsi|alsi}", file=sys.stderr)
        return 2
    platform = argv[0]
    host = HOSTS[platform]
    entities = ENTITIES_AGSI if platform == "agsi" else ENTITIES_ALSI
    started = now_iso()
    s3 = s3_client()
    files = []
    failures = []
    for entity, query in entities.items():
        entity_failed = False
        for date_from, date_to in tail_windows():
            body = None
            last_err = None
            for attempt in range(3):
                try:
                    body = fetch(host, query, date_from, date_to)
                    if isinstance(body, dict) and body.get("error"):
                        last_err = _redact(
                            f"api error body: {body.get('message')}")
                        body = None
                        break
                    break
                except Exception as exc:  # noqa: BLE001
                    last_err = _redact(
                        f"{type(exc).__name__}: {str(exc)[:160]}")
                    time.sleep(5 * (attempt + 1))
            if body is None:
                entity_failed = True
                failures.append({"entity": entity, "from": date_from,
                                 "to": date_to, "error": last_err})
                print(f"FAILED {entity} {date_from}_{date_to} {last_err}",
                      flush=True)
            else:
                data = json.dumps(body).encode()
                vkey = (f"{VAULT_PREFIX}/{platform}/{entity}/"
                        f"{date_from}_{date_to}.json")
                try:
                    digest = put_verified(s3, vkey, data)
                    files.append({"key": vkey, "bytes": len(data),
                                  "sha256": digest})
                    print(f"OK {entity} {date_from}_{date_to} "
                          f"rows={len(body.get('data', []))}", flush=True)
                except Exception as exc:  # noqa: BLE001
                    entity_failed = True
                    failures.append({"entity": entity, "from": date_from,
                                     "to": date_to,
                                     "error": _redact(str(exc)[:200])})
                    print(f"FAILED upload {entity} {date_from}_{date_to} "
                          f"{exc}", flush=True)
            time.sleep(1.2)
        if entity_failed:
            print(f"ENTITY FAILED {entity}", flush=True)
        else:
            print(f"ENTITY DONE {entity}", flush=True)
    try:
        write_receipt(s3, platform, started, files, failures)
    except Exception as exc:  # noqa: BLE001
        print(f"FAILED receipt write: {exc}", flush=True)
        return 1
    failed_entities = sorted({f["entity"] for f in failures})
    print(f"ALL DONE platform={platform} files={len(files)} "
          f"failed_entities={failed_entities if failed_entities else 'none'}",
          flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
