#!/usr/bin/env python3
"""PXD014852 LFQ.msf streamed PRIDE -> B2. Runs OFF-VM (GitHub Actions only).

The file is 53,045,747,712 bytes and the local VM's egress moves it at
~0.3-2.5 MB/s (days). This script runs on a GitHub-hosted runner and
streams the file from PRIDE to Backblaze B2 without it ever landing on
runner disk (~14 GB free): each 32 MiB part is fetched from PRIDE with
an HTTP Range request into a single in-memory buffer, hashed (SHA-256,
SHA-1, MD5) and uploaded as one part of a B2 multipart upload via
boto3. At most one part (~32 MiB) exists in memory at a time.

Design adapted from the estate's local stream_to_b2.py (PXD013831):
the stream lands on an intermediate key (.../LFQ.msf.streaming). The
SHA-256 is only known when the stream ends, and S3 object metadata can
only be set at multipart create time, so on completion the
intermediate object is server-side multipart-copied to the final key
with the sha256 metadata set at create, the final object is
HEAD-verified (size, stored x-amz-meta-sha256, composite ETag), and
the intermediate is deleted.

Verification:
- served size (HEAD on source) == PRIDE-listed size, checked at start;
- incremental SHA-1 == PRIDE-published SHA-1 for the file
  (54ba5eebd209dce3e3931677326d85f4a2f7a247, from the PRIDE API file
  record for PXD014852/LFQ.msf, read 2026-12-12);
- final object HEAD: size matches, stored sha256 metadata matches the
  incremental stream SHA-256, and the object ETag matches the S3
  multipart composite computed from the per-part MD5s.

Any verification failure exits nonzero. A final RESULT JSON line is
printed for the run log.

Env: B2_KEY_ID, B2_APP_KEY (required), B2_BUCKET (default
kilambi-research).
"""
import hashlib, json, os, sys, time, urllib.request, urllib.error

PXD = "PXD014852"
FNAME = "LFQ.msf"
URL = ("https://ftp.pride.ebi.ac.uk/pride/data/archive/2020/08/"
       "PXD014852/LFQ.msf")
EXPECTED = 53045747712
PRIDE_SHA1 = "54ba5eebd209dce3e3931677326d85f4a2f7a247"
BUCKET = os.environ.get("B2_BUCKET", "kilambi-research")
FINAL_KEY = f"meningioma/v1/pride-results/{PXD}/{FNAME}"
INTER_KEY = FINAL_KEY + ".streaming"
PART = 32 * 1024 * 1024  # 32 MiB
NPARTS = -(-EXPECTED // PART)
READ_CHUNK = 8 * 1024 * 1024
MAX_ATTEMPTS = 20
UA = {"User-Agent": "meningioma-research/1.0 (kilambi research data acquisition)"}

_s3 = None


def s3():
    global _s3
    if _s3 is None:
        import boto3
        from botocore.config import Config
        _s3 = boto3.client(
            "s3", endpoint_url="https://s3.us-east-005.backblazeb2.com",
            aws_access_key_id=os.environ["B2_KEY_ID"],
            aws_secret_access_key=os.environ["B2_APP_KEY"],
            config=Config(retries={"max_attempts": 1}))
    return _s3


def log(rec):
    rec["at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    print(json.dumps(rec), flush=True)


def fetch_range(start, end):
    """Fetch bytes [start, end] inclusive; verify length and range."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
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
            wait = min(60, 5 * attempt)
            log({"event": "range_retry", "start": start, "end": end,
                 "attempt": attempt, "err": str(e)[:200], "wait": wait})
            time.sleep(wait)


def abort_stale_mpus(key):
    """Abort any incomplete multipart uploads on a key (rerun hygiene)."""
    c = s3()
    resp = c.list_multipart_uploads(Bucket=BUCKET, Prefix=key)
    for up in resp.get("Uploads", []):
        if up["Key"] == key:
            c.abort_multipart_upload(Bucket=BUCKET, Key=key,
                                     UploadId=up["UploadId"])
            log({"event": "aborted_stale_mpu", "key": key,
                 "upload_id": up["UploadId"]})


def upload_part_with_retry(key, uid, n, data):
    c = s3()
    for attempt in range(1, MAX_ATTEMPTS + 1):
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
            wait = min(60, 5 * attempt)
            log({"event": "part_upload_retry", "part": n,
                 "attempt": attempt, "err": str(e)[:200], "wait": wait})
            time.sleep(wait)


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
         "part_size": PART})

    abort_stale_mpus(INTER_KEY)
    abort_stale_mpus(FINAL_KEY)

    uid = c.create_multipart_upload(Bucket=BUCKET, Key=INTER_KEY)["UploadId"]
    log({"event": "mpu_created", "key": INTER_KEY})

    sha256 = hashlib.sha256()
    sha1 = hashlib.sha1()
    part_md5 = {}
    parts = {}
    run_start = time.time()
    try:
        for n in range(1, NPARTS + 1):
            start = (n - 1) * PART
            end = min(start + PART, EXPECTED) - 1
            data = fetch_range(start, end)
            sha256.update(data)
            sha1.update(data)
            md5 = hashlib.md5(data).hexdigest()
            part_md5[n] = md5
            etag = upload_part_with_retry(INTER_KEY, uid, n, data)
            parts[n] = {"ETag": etag, "PartNumber": n}
            size = end - start + 1
            del data
            if n % 20 == 0 or n == NPARTS:
                done_bytes = min(n * PART, EXPECTED)
                elapsed = max(1.0, time.time() - run_start)
                log({"event": "progress", "part": n, "of": NPARTS,
                     "bytes_uploaded": done_bytes,
                     "pct": round(100.0 * done_bytes / EXPECTED, 2),
                     "rate_MBps": round(done_bytes / elapsed / 1e6, 2)})
    except Exception:
        log({"event": "stream_failed_aborting_mpu", "key": INTER_KEY})
        try:
            c.abort_multipart_upload(Bucket=BUCKET, Key=INTER_KEY,
                                     UploadId=uid)
        except Exception:
            pass
        raise

    sha256_hex = sha256.hexdigest()
    sha1_hex = sha1.hexdigest()
    sha1_ok = sha1_hex == PRIDE_SHA1
    log({"event": "stream_complete", "sha256": sha256_hex,
         "sha1": sha1_hex, "sha1_matches_pride": sha1_ok})
    if not sha1_ok:
        log({"event": "abort_sha1_mismatch",
             "expected_pride_sha1": PRIDE_SHA1})
        c.abort_multipart_upload(Bucket=BUCKET, Key=INTER_KEY,
                                 UploadId=uid)
        return 3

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

    # Server-side multipart copy to the final key, setting the sha256
    # metadata at create time.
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
    result = {"status": "vaulted", "project": PXD, "file": FNAME,
              "key": FINAL_KEY, "bucket": BUCKET, "bytes": EXPECTED,
              "sha256": sha256_hex, "sha1": sha1_hex,
              "pride_published_sha1": PRIDE_SHA1,
              "sha1_matches_pride": sha1_ok, "etag": etag,
              "etag_matches_composite": etag == composite,
              "method": "GitHub Actions: streamed PRIDE->B2, 32 MiB "
                        "ranged parts, no runner-disk copy; metadata "
                        "set via server-side multipart copy",
              "completed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                            time.gmtime())}
    print("RESULT " + json.dumps(result), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
