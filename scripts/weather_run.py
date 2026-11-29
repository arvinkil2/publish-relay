#!/usr/bin/env python3
"""Weather panel runner for GitHub Actions (off-VM EU Gas weather lane).

The five keyless weather collectors and the panel builder in
scripts/weather/ were written for the VM tree: every script computes
BASE = dirname(dirname(abspath(__file__))), reads its raw bank from
<BASE>/data/raw/weather/<source>/ and (the builder) writes its three
CSVs to <BASE>/data/. In this repo the scripts sit at
scripts/weather/*.py, so their BASE is the repo's scripts/ directory
and the whole tree reproduces itself with no patch to any of them:

    scripts/weather/*.py            the six unmodified scripts
    scripts/data/raw/weather/...    the raw bank (downloaded, then
                                    re-uploaded when it changes)
    scripts/data/weather_*.csv      the built panel outputs

Run sequence:
  1. Download the banked raw weather files from the B2 vault prefix
     gas-storage/raw/weather/ into scripts/data/raw/weather/,
     skipping files whose size and stored SHA-256 already match.
  2. Run the five collectors (each is resumable and skips what it
     already holds, so on a warm bank only the new tail fetches),
     then build_weather_series.py. Every step's exit code is kept.
  3. Upload every new or changed raw file back to
     gas-storage/raw/weather/ with its SHA-256 stored as object
     metadata and HEAD-verified, the vault_gas.py / gie_tail.py
     discipline. On the first run (empty vault) this step is also
     the one-time seed: the collectors re-bank the full history from
     the public sources on the runner's network.
  4. Upload the three panel CSVs to gas-storage/weather-panel/.
  5. Write a run receipt to
     gas-storage/offvm-runs/weather/<UTC date>.json carrying the
     per-step exit codes and the built panel's last date per country.

Environment: B2_KEY_ID, B2_APP_KEY; B2_ENDPOINT, B2_REGION and
B2_BUCKET default to the publish relay's values. Test hooks (never
set by the workflow): WEATHER_RUN_WORK overrides the scripts root,
WEATHER_RUN_SKIP_DOWNLOAD / WEATHER_RUN_SKIP_COLLECTORS /
WEATHER_RUN_SKIP_UPLOAD skip a phase, and with no B2 credentials in
the environment the runner stays offline (no vault writes; the
receipt is written locally next to the panel CSVs instead).
"""
import csv
import hashlib
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

BUCKET = os.environ.get("B2_BUCKET", "kilambi-research")
RAW_PREFIX = "gas-storage/raw/weather"
PANEL_PREFIX = "gas-storage/weather-panel"
RECEIPT_PREFIX = "gas-storage/offvm-runs/weather"

COLLECTORS = ["collect_dwd.py", "collect_knmi.py",
              "collect_meteofrance.py", "collect_geosphere.py",
              "collect_ghcn.py"]
BUILDER = "build_weather_series.py"
PANEL_FILES = ["weather_national_daily.csv", "weather_station_daily.csv",
               "weather_station_audit.csv"]

CONTENT_TYPES = {".json": "application/json", ".csv": "text/csv",
                 ".txt": "text/plain", ".zip": "application/zip",
                 ".gz": "application/gzip"}


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def work_root() -> str:
    """The directory the six scripts treat as their parent of
    weather/: in the repo, this runner's own directory (scripts/)."""
    override = os.environ.get("WEATHER_RUN_WORK")
    if override:
        return os.path.abspath(override)
    return os.path.dirname(os.path.abspath(__file__))


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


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
    digest = sha256_bytes(data)
    ext = os.path.splitext(key)[1].lower()
    ctype = CONTENT_TYPES.get(ext, "application/octet-stream")
    last = None
    for attempt in range(3):
        try:
            s3.put_object(Bucket=BUCKET, Key=key, Body=data,
                          ContentType=ctype, Metadata={"sha256": digest})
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


def list_vault(s3, prefix: str) -> dict:
    """key -> ContentLength for every object under prefix."""
    out = {}
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            out[obj["Key"]] = int(obj["Size"])
    return out


def download_bank(s3, raw_dir: str) -> dict:
    """Pull every vault object under RAW_PREFIX into raw_dir, skipping
    files that already match on size and (when the object carries
    one) stored SHA-256. Returns counts."""
    objects = list_vault(s3, RAW_PREFIX + "/")
    stats = {"vault_objects": len(objects), "downloaded": 0,
             "downloaded_bytes": 0, "skipped": 0, "failed": []}
    for key in sorted(objects):
        rel = key[len(RAW_PREFIX) + 1:]
        if not rel or rel.endswith("/"):
            continue
        dest = os.path.join(raw_dir, *rel.split("/"))
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        if os.path.exists(dest) and os.path.getsize(dest) == objects[key]:
            try:
                head = s3.head_object(Bucket=BUCKET, Key=key)
                want = (head.get("Metadata") or {}).get("sha256")
            except Exception:  # noqa: BLE001
                want = None
            if want is None or sha256_file(dest) == want.lower():
                stats["skipped"] += 1
                continue
        try:
            with open(dest + ".tmp", "wb") as fh:
                s3.download_fileobj(BUCKET, key, fh)
            os.replace(dest + ".tmp", dest)
            stats["downloaded"] += 1
            stats["downloaded_bytes"] += os.path.getsize(dest)
            print(f"DOWN {key} {objects[key]} bytes", flush=True)
        except Exception as exc:  # noqa: BLE001
            stats["failed"].append({"key": key, "error": str(exc)[:200]})
            print(f"FAILED download {key}: {exc}", flush=True)
    print(f"DOWNLOAD DONE vault={stats['vault_objects']} "
          f"downloaded={stats['downloaded']} skipped={stats['skipped']} "
          f"failed={len(stats['failed'])}", flush=True)
    return stats


def snapshot_tree(root: str) -> dict:
    """relpath -> (size, sha256) for every file under root."""
    out = {}
    for dirpath, _dirs, files in os.walk(root):
        for fname in files:
            path = os.path.join(dirpath, fname)
            rel = os.path.relpath(path, root).replace(os.sep, "/")
            out[rel] = (os.path.getsize(path), sha256_file(path))
    return out


def run_step(weather_dir: str, script: str) -> dict:
    started = time.time()
    print(f"=== RUN {script} {now_iso()}", flush=True)
    proc = subprocess.run([sys.executable, os.path.join(weather_dir, script)],
                          cwd=weather_dir)
    rec = {"script": script, "exit_code": proc.returncode,
           "seconds": round(time.time() - started, 1)}
    print(f"=== END {script} exit={proc.returncode} "
          f"({rec['seconds']}s)", flush=True)
    return rec


def upload_changed(s3, raw_dir: str, before: dict, after: dict) -> list:
    """Upload raw files that are new or whose hash changed since the
    pre-collector snapshot. Returns the uploaded file records."""
    uploaded = []
    for rel in sorted(after):
        if before.get(rel) == after[rel]:
            continue
        path = os.path.join(raw_dir, *rel.split("/"))
        with open(path, "rb") as fh:
            data = fh.read()
        key = f"{RAW_PREFIX}/{rel}"
        digest = put_verified(s3, key, data)
        uploaded.append({"key": key, "bytes": len(data), "sha256": digest})
        print(f"UP {key} {len(data)} bytes", flush=True)
    print(f"UPLOAD DONE raw files={len(uploaded)}", flush=True)
    return uploaded


def panel_last_dates(panel_csv: str) -> dict:
    """country -> last date with a computed national mean in the built
    panel (low_coverage rows carry no value and do not count)."""
    last = {}
    if not os.path.exists(panel_csv):
        return last
    with open(panel_csv, newline="") as fh:
        for row in csv.DictReader(fh):
            if (row.get("tmean_pw_c") or "").strip():
                country, day = row["country"], row["date"]
                if country not in last or day > last[country]:
                    last[country] = day
    return last


def main() -> int:
    started = now_iso()
    root = work_root()
    weather_dir = os.path.join(root, "weather")
    data_dir = os.path.join(root, "data")
    raw_dir = os.path.join(data_dir, "raw", "weather")
    os.makedirs(raw_dir, exist_ok=True)

    online = bool(os.environ.get("B2_KEY_ID") and os.environ.get("B2_APP_KEY"))
    s3 = s3_client() if online else None
    if not online:
        print("OFFLINE: no B2 credentials in env; vault phases skipped",
              flush=True)

    failures = []
    download_stats = None
    if online and not os.environ.get("WEATHER_RUN_SKIP_DOWNLOAD"):
        download_stats = download_bank(s3, raw_dir)
        failures += [{"step": "download", **f}
                     for f in download_stats["failed"]]

    before = snapshot_tree(raw_dir)

    steps = []
    if not os.environ.get("WEATHER_RUN_SKIP_COLLECTORS"):
        for script in COLLECTORS:
            steps.append(run_step(weather_dir, script))
    steps.append(run_step(weather_dir, BUILDER))
    for step in steps:
        if step["exit_code"] != 0:
            failures.append({"step": step["script"],
                             "exit_code": step["exit_code"]})

    after = snapshot_tree(raw_dir)

    uploaded_raw = []
    uploaded_panel = []
    if online and not os.environ.get("WEATHER_RUN_SKIP_UPLOAD"):
        try:
            uploaded_raw = upload_changed(s3, raw_dir, before, after)
        except Exception as exc:  # noqa: BLE001
            failures.append({"step": "upload_raw", "error": str(exc)[:200]})
            print(f"FAILED raw upload phase: {exc}", flush=True)
        for fname in PANEL_FILES:
            path = os.path.join(data_dir, fname)
            if not os.path.exists(path):
                failures.append({"step": "upload_panel",
                                 "error": f"missing {fname}"})
                continue
            try:
                with open(path, "rb") as fh:
                    data = fh.read()
                key = f"{PANEL_PREFIX}/{fname}"
                digest = put_verified(s3, key, data)
                uploaded_panel.append({"key": key, "bytes": len(data),
                                       "sha256": digest})
                print(f"UP {key} {len(data)} bytes", flush=True)
            except Exception as exc:  # noqa: BLE001
                failures.append({"step": "upload_panel", "file": fname,
                                 "error": str(exc)[:200]})
                print(f"FAILED panel upload {fname}: {exc}", flush=True)

    receipt = {
        "platform": "weather",
        "run_started": started,
        "run_finished": now_iso(),
        "bucket": BUCKET,
        "steps": steps,
        "download": download_stats,
        "raw_uploaded": uploaded_raw,
        "panel_uploaded": uploaded_panel,
        "panel_last_dates": panel_last_dates(
            os.path.join(data_dir, "weather_national_daily.csv")),
        "failures": failures,
    }
    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if online:
        key = f"{RECEIPT_PREFIX}/{day}.json"
        try:
            put_verified(s3, key, json.dumps(receipt, indent=1).encode())
            print(f"RECEIPT {key}", flush=True)
        except Exception as exc:  # noqa: BLE001
            print(f"FAILED receipt write: {exc}", flush=True)
            return 1
    else:
        local = os.path.join(data_dir, "weather_run_receipt.json")
        with open(local, "w") as fh:
            json.dump(receipt, fh, indent=1)
        print(f"RECEIPT (local, offline) {local}", flush=True)

    print(f"ALL DONE platform=weather steps={len(steps)} "
          f"raw_uploaded={len(uploaded_raw)} "
          f"failures={len(failures)}", flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
