#!/usr/bin/env python3
"""PXD014823 Php.msf streamed PRIDE -> B2, PARALLEL parts. Runs OFF-VM
(GitHub Actions only).

Generalized 2026-12-12 from the PXD014852 fetcher (same design and
code, constants changed for this file): the VM's egress moves files
of this size at ~0.3-2.5 MB/s (days); the runner streams the file in
32 MiB ranged parts, never landing on runner disk. This version
pulls parts with 6 concurrent worker threads: each worker fetches one 32 MiB part
from PRIDE by HTTP Range into memory, hashes it (MD5), uploads it as
its fixed part number of a B2 multipart upload, and records the ETag.
At most ~6 parts (~192 MiB) exist in memory at once; nothing lands on
runner disk. (The PXD014852 build's first parallel version used 12 workers;
PRIDE refused connections under that concurrency and one part
exhausted its retry ladder inside a refusal burst, failing that run
at 14.6%. This design therefore runs 6 workers, 12 attempts per
part, and a backoff ladder long enough to ride out a multi-minute
refusal burst.)

Verification (nothing is trusted from the fetch side alone):
- served size (HEAD on source) == PRIDE-listed size, checked at start;
- the completed intermediate object's HEAD size and its ETag must
  match the S3 multipart composite computed from the per-part MD5s;
- the whole file is then read back from B2 in 32 MiB ranged chunks
  (hash-only, bytes discarded): the SHA-1 must equal PRIDE's published
  SHA-1 for the file (a2551f2269ffa5793994c647f9f8c8aceb465663, PRIDE
  API file record, read 2026-12-12) and the SHA-256 from the same
  read-back is set as metadata on the final key;
- the intermediate object is server-side multipart-copied to the final
  key with the sha256 metadata set at create; the final object is
  HEAD-verified (size, stored x-amz-meta-sha256, composite ETag) and
  the intermediate is deleted.

Any verification failure exits nonzero. A part that exhausts its 12
attempts fails the run loudly. A final RESULT JSON line is printed.

Env: B2_KEY_ID, B2_APP_KEY (required), B2_BUCKET (default
kilambi-research).
"""
import hashlib, json, os, sys, threading, time
import urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor

PXD = "PXD014823"
FNAME = "Php.msf"
URL = ("https://ftp.pride.ebi.ac.uk/pride/data/archive/2020/08/"
       "PXD014823/Php.msf")
EXPECTED = 18812665856
PRIDE_SHA1 = "a2551f2269ffa5793994c647f9f8c8aceb465663"
BUCKET = os.environ.get("B2_BUCKET", "kilambi-research")
FINAL_KEY = f"meningioma/v1/pride-results/{PXD}/{FNAME}"
INTER_KEY = FINAL_KEY + ".streaming"
PART = 32 * 1024 * 1024  # 32 MiB
NPARTS = -(-EXPECTED // PART)  # 561
READ_CHUNK = 8 * 1024 * 1024
MAX_ATTEMPTS = 12
WORKERS = 6
UA = {"User-Agent": "meningioma-research/1.0 (kilambi research data acquisition)"}

_s3 = None
_s3_lock = threading.Lock()


def s3():
    global _s3
    if _s3 is None:
        with _s3_lock:
            if _s3 is None:
                import boto3
                from botocore.config import Config
                _s3 = boto3.client(
                    "s3",
                    endpoint_url="https://s3.us-east-005.backblazeb2.com",
                    aws_access_key_id=os.environ["B2_KEY_ID"],
                    aws_secret_access_key=os.environ["B2_APP_KEY"],
                    config=Config(retries={"max_attempts": 1}))
    return _s3


def log(rec):
    rec["at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    print(json.dumps(rec), flush=True)


BACKOFF_LADDER = [5, 10, 20, 40, 80, 120, 180, 240, 300, 300, 300]


def backoff(attempt):
    """Wait before retry `attempt` (1-based). The ladder sums to ~28
    minutes across 11 waits, so a part can ride out a multi-minute
    PRIDE refusal burst instead of dying inside one."""
    idx = min(attempt - 1, len(BACKOFF_LADDER) - 1)
    return BACKOFF_LADDER[idx]


FAILED = threading.Event()


def fetch_range(start, end, part_no):
    """Fetch bytes [start, end] inclusive; verify length. Up to
    MAX_ATTEMPTS tries; bails early if another part has failed."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        if FAILED.is_set():
            raise IOError(f"part {part_no}: aborted, another part failed")
        try:
            req = urllib.request.Request(
                URL, headers={**UA, "Range": f"bytes={start}-{end}"})
            buf = bytearray()
            with urllib.request.urlopen(req, timeout=300) as r:
                if r.status != 206:
                    raise IOError(f"range request status {r.status}")
                while True:
                    chunk = r.read(READ_CHUNK)
                    if not chunk:
                        break
                    buf += chunk
            if len(buf) != end - start + 1:
                raise IOError(f"short read: {len(buf)} of {end - start + 1}")
            return bytes(buf)
        except Exception as e:
            if attempt == MAX_ATTEMPTS:
                raise
            wait = backoff(attempt)
            log({"event": "range_retry", "part": part_no,
                 "attempt": attempt, "err": str(e)[:200], "wait": wait})
            time.sleep(wait)


def upload_part_with_retry(key, uid, n, data):
    c = s3()
    for attempt in range(1, MAX_ATTEMPTS + 1):
        if FAILED.is_set():
            raise IOError(f"part {n}: aborted, another part failed")
        try:
            r = c.upload_part(Bucket=BUCKET, Key=key, PartNumber=n,
                              UploadId=uid, Body=data)
            etag = r.get("ETag")
            if etag:
                return etag
            raise IOError("upload_part returned no ETag")
        except Exception as e:
            if attempt == MAX_ATTEMPTS:
                raise
            wait = backoff(attempt)
            log({"event": "part_upload_retry", "part": n,
                 "attempt": attempt, "err": str(e)[:200], "wait": wait})
            time.sleep(wait)


class Progress:
    def __init__(self):
        self.lock = threading.Lock()
        self.parts_done = 0
        self.bytes_done = 0
        self.readback_bytes = 0
        self.phase = "fetch"
        self.t0 = time.time()

    def part_done(self, size):
        with self.lock:
            self.parts_done += 1
            self.bytes_done += size

    def readback_add(self, size):
        with self.lock:
            self.readback_bytes += size

    def snapshot(self):
        with self.lock:
            return (self.parts_done, self.bytes_done,
                    self.readback_bytes, self.phase)


PROG = Progress()


def progress_thread():
    while not FAILED.is_set():
        time.sleep(30)
        pd, bd, rb, phase = PROG.snapshot()
        elapsed = max(1.0, time.time() - PROG.t0)
        if phase == "fetch":
            log({"event": "progress", "phase": "fetch",
                 "parts_done": pd, "of": NPARTS, "bytes": bd,
                 "pct": round(100.0 * bd / EXPECTED, 2),
                 "elapsed_s": round(elapsed),
                 "rate_MBps": round(bd / elapsed / 1e6, 2)})
        else:
            log({"event": "progress", "phase": phase,
                 "readback_bytes": rb,
                 "pct": round(100.0 * rb / EXPECTED, 2),
                 "elapsed_s": round(elapsed)})


def do_part(uid, n):
    """Fetch, hash, upload one part. Returns (n, etag, md5hex, size)."""
    if FAILED.is_set():
        raise IOError(f"part {n}: aborted, another part failed")
    start = (n - 1) * PART
    end = min(start + PART, EXPECTED) - 1
    data = fetch_range(start, end, n)
    md5 = hashlib.md5(data).hexdigest()
    etag = upload_part_with_retry(INTER_KEY, uid, n, data)
    size = end - start + 1
    del data
    PROG.part_done(size)
    return n, etag, md5, size


def abort_stale_mpus(key):
    c = s3()
    resp = c.list_multipart_uploads(Bucket=BUCKET, Prefix=key)
    for up in resp.get("Uploads", []):
        if up["Key"] == key:
            c.abort_multipart_upload(Bucket=BUCKET, Key=key,
                                     UploadId=up["UploadId"])
            log({"event": "aborted_stale_mpu", "key": key,
                 "upload_id": up["UploadId"]})


def head(key):
    c = s3()
    try:
        return c.head_object(Bucket=BUCKET, Key=key)
    except Exception:
        return None


def main():
    if not os.environ.get("B2_KEY_ID") or not os.environ.get("B2_APP_KEY"):
        print("B2_KEY_ID / B2_APP_KEY missing", file=sys.stderr)
        return 2
    c = s3()
    run_start = time.time()

    # Idempotence: a complete final object means we are done.
    h = head(FINAL_KEY)
    if h and int(h.get("ContentLength", 0)) == EXPECTED \
            and h.get("Metadata", {}).get("sha256"):
        log({"event": "already_vaulted", "key": FINAL_KEY,
             "size": h["ContentLength"],
             "sha256_meta": h["Metadata"]["sha256"]})
        print("RESULT " + json.dumps(
            {"status": "already_vaulted", "key": FINAL_KEY,
             "bytes": EXPECTED,
             "sha256": h["Metadata"]["sha256"]}), flush=True)
        return 0

    # Verify the served size before moving a single byte.
    req = urllib.request.Request(URL, method="HEAD", headers=UA)
    with urllib.request.urlopen(req, timeout=120) as r:
        served = int(r.headers["Content-Length"])
        accept_ranges = r.headers.get("Accept-Ranges", "")
    if served != EXPECTED:
        log({"event": "abort_size_mismatch", "served": served,
             "expected": EXPECTED})
        return 2
    log({"event": "source_verified", "served": served,
         "accept_ranges": accept_ranges, "parts": NPARTS,
         "part_size": PART, "workers": WORKERS})

    abort_stale_mpus(INTER_KEY)
    abort_stale_mpus(FINAL_KEY)

    uid = c.create_multipart_upload(Bucket=BUCKET, Key=INTER_KEY)["UploadId"]
    log({"event": "mpu_created", "key": INTER_KEY})

    pt = threading.Thread(target=progress_thread, daemon=True)
    pt.start()

    parts = {}
    part_md5 = {}
    fetch_start = time.time()
    failed_err = None
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(do_part, uid, n): n
                for n in range(1, NPARTS + 1)}
        from concurrent.futures import as_completed
        try:
            for fut in as_completed(futs):
                n, etag, md5, size = fut.result()
                parts[n] = {"ETag": etag, "PartNumber": n}
                part_md5[n] = md5
        except Exception as e:
            failed_err = e
            FAILED.set()
            for fut in futs:
                fut.cancel()
    if failed_err is not None:
        log({"event": "stream_failed_aborting_mpu", "key": INTER_KEY,
             "err": str(failed_err)[:300],
             "parts_completed": len(parts)})
        try:
            c.abort_multipart_upload(Bucket=BUCKET, Key=INTER_KEY,
                                     UploadId=uid)
        except Exception:
            pass
        return 6

    fetch_elapsed = time.time() - fetch_start
    fetch_rate = EXPECTED / max(1.0, fetch_elapsed) / 1e6
    log({"event": "all_parts_uploaded", "parts": NPARTS,
         "fetch_elapsed_s": round(fetch_elapsed),
         "fetch_rate_MBps": round(fetch_rate, 2)})

    c.complete_multipart_upload(
        Bucket=BUCKET, Key=INTER_KEY, UploadId=uid,
        MultipartUpload={"Parts": [parts[n] for n in range(1, NPARTS + 1)]})
    log({"event": "intermediate_completed", "key": INTER_KEY})

    composite = hashlib.md5(b"".join(
        bytes.fromhex(part_md5[n]) for n in range(1, NPARTS + 1))
    ).hexdigest() + f"-{NPARTS}"

    h = head(INTER_KEY)
    inter_etag = (h.get("ETag") or "").strip('"') if h else None
    inter_size = int(h.get("ContentLength", 0)) if h else 0
    log({"event": "intermediate_head", "size": inter_size,
         "etag": inter_etag, "etag_matches": inter_etag == composite})
    if inter_size != EXPECTED or inter_etag != composite:
        log({"event": "abort_intermediate_mismatch"})
        return 4

    # Read-back verification: hash the whole object from B2.
    PROG.phase = "readback"
    sha256 = hashlib.sha256()
    sha1 = hashlib.sha1()
    total = 0
    for start in range(0, EXPECTED, PART):
        end = min(start + PART, EXPECTED) - 1
        want = end - start + 1
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                got = 0
                r = c.get_object(Bucket=BUCKET, Key=INTER_KEY,
                                 Range=f"bytes={start}-{end}")
                body = r["Body"]
                # hash into per-chunk copies so a retry cannot
                # double-count bytes in the running hashes
                s256 = sha256.copy()
                s1 = sha1.copy()
                while True:
                    chunk = body.read(READ_CHUNK)
                    if not chunk:
                        break
                    s256.update(chunk)
                    s1.update(chunk)
                    got += len(chunk)
                if got != want:
                    raise IOError(f"readback short: {got} of {want}")
                sha256, sha1 = s256, s1
                break
            except Exception as e:
                if attempt == MAX_ATTEMPTS:
                    log({"event": "abort_readback_failed",
                         "at_byte": start, "err": str(e)[:200]})
                    return 7
                time.sleep(backoff(attempt))
        total += want
        PROG.readback_add(want)

    sha256_hex = sha256.hexdigest()
    sha1_hex = sha1.hexdigest()
    sha1_ok = sha1_hex == PRIDE_SHA1
    log({"event": "readback_complete", "bytes": total,
         "sha256": sha256_hex, "sha1": sha1_hex,
         "sha1_matches_pride": sha1_ok})
    if total != EXPECTED or not sha1_ok:
        log({"event": "abort_readback_mismatch",
             "expected_pride_sha1": PRIDE_SHA1})
        try:
            c.delete_object(Bucket=BUCKET, Key=INTER_KEY)
        except Exception:
            pass
        return 3

    # Server-side multipart copy to the final key, setting the sha256
    # metadata at create time (known now, from the read-back).
    cuid = c.create_multipart_upload(
        Bucket=BUCKET, Key=FINAL_KEY,
        Metadata={"sha256": sha256_hex})["UploadId"]
    copy_parts = {}
    for n in range(1, NPARTS + 1):
        start = (n - 1) * PART
        end = min(start + PART, EXPECTED) - 1
        r = c.upload_part_copy(
            Bucket=BUCKET, Key=FINAL_KEY, PartNumber=n, UploadId=cuid,
            CopySource={"Bucket": BUCKET, "Key": INTER_KEY},
            CopySourceRange=f"bytes {start}-{end}")
        copy_parts[n] = {"ETag": r["CopyPartResult"]["ETag"],
                         "PartNumber": n}
    c.complete_multipart_upload(
        Bucket=BUCKET, Key=FINAL_KEY, UploadId=cuid,
        MultipartUpload={"Parts": [copy_parts[n]
                                   for n in range(1, NPARTS + 1)]})
    log({"event": "copy_complete", "key": FINAL_KEY})

    h = head(FINAL_KEY)
    size = int(h.get("ContentLength", 0)) if h else 0
    meta = h.get("Metadata", {}).get("sha256") if h else None
    etag = (h.get("ETag") or "").strip('"') if h else None
    ok = (size == EXPECTED and meta == sha256_hex and etag == composite)
    log({"event": "final_head", "size": size, "sha256_meta": meta,
         "sha256_matches": meta == sha256_hex, "etag": etag,
         "etag_matches": etag == composite, "verified": ok})
    if not ok:
        return 5

    c.delete_object(Bucket=BUCKET, Key=INTER_KEY)
    elapsed = time.time() - run_start
    result = {"status": "vaulted", "project": PXD, "file": FNAME,
              "key": FINAL_KEY, "bucket": BUCKET, "bytes": EXPECTED,
              "sha256": sha256_hex, "sha1": sha1_hex,
              "pride_published_sha1": PRIDE_SHA1,
              "sha1_matches_pride": sha1_ok, "etag": etag,
              "etag_matches_composite": etag == composite,
              "parts": NPARTS, "workers": WORKERS,
              "fetch_rate_MBps": round(fetch_rate, 2),
              "elapsed_s": round(elapsed),
              "avg_rate_MBps": round(EXPECTED / max(1.0, elapsed) / 1e6, 2),
              "method": "GitHub Actions: streamed PRIDE->B2, 32 MiB "
                        "ranged parts, 6 parallel workers, no "
                        "runner-disk copy; verified by B2 read-back "
                        "SHA-1 vs PRIDE published SHA-1; sha256 "
                        "metadata set via server-side multipart copy",
              "completed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                            time.gmtime())}
    print("RESULT " + json.dumps(result), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
