#!/usr/bin/env python3
"""PXD014852 LFQ.msf PRIDE -> B2, RESUMABLE parts design (v3).
Runs OFF-VM (GitHub Actions only).

Why v3 exists (diagnosis of run 48973880680, 2026-12-12): the v2
parallel fetcher did NOT fail in the fetch. All 1,581 parts landed
(15:09:42Z, 5.36 MB/s), the intermediate object completed and
HEAD-verified, and the whole-file read-back finished at 15:21:28Z
with SHA-1 matching PRIDE exactly. The run then died in the FINAL
COPY step: UploadPartCopy rejected the CopySourceRange because the
code sent "bytes 0-33554431" (space) instead of the required
"bytes=0-33554431" (equals sign) - botocore ClientError
InvalidArgument, exit 1, seconds after verification had succeeded.
Because v2 coupled fetch, assembly, verification and copy into one
all-or-nothing run, a fully verified 53 GB file had to be re-fetched
from scratch on any late failure. (A sibling run, 48973667733, died
in 11 s when PRIDE refused the un-retried opening HEAD request.)

v3 design (Arvin, 2026-12-12): the vault is the state.
- FETCH: each 32 MiB chunk is uploaded as its own standalone object
  under meningioma/v1/pride-results/PXD014852/parts/part-NNNNN and
  verified on landing (size from the bucket listing, MD5 via the
  single-PUT ETag). On any (re)start the fetcher lists the part
  objects already in the vault, skips every part present at the
  correct size, and fetches only the missing ones from PRIDE
  (6 workers, 12 attempts per part, backoff ladder
  5/10/20/40/80/120/180/240/300/300/300 s). No failure path deletes
  a landed part object. If the assembled intermediate already
  exists at full size, the fetch phase is skipped entirely.
- ASSEMBLY: when all 1,581 parts are present, the intermediate
  object (LFQ.msf.streaming) is assembled server-side by multipart
  copy FROM THE VAULTED PARTS - PRIDE is never re-read.
- VERIFICATION (separate, independently retryable): the assembled
  intermediate is read back from B2 in 32 MiB ranged chunks
  (hash-only) and its SHA-1 compared to PRIDE's published SHA-1
  (54ba5eebd209dce3e3931677326d85f4a2f7a247, PRIDE API file record,
  read 2026-12-12). A dropped connection retries the read only;
  nothing is discarded on any verification failure. A rerun with
  the intermediate present goes straight to this step.
- FINALIZE: only after the SHA-1 matches, the intermediate is
  server-side multipart-copied to the final key with the read-back
  SHA-256 set as metadata at create (CopySourceRange in the correct
  "bytes=first-last" form - the v2 bug fixed). The final object is
  HEAD-verified (size, stored x-amz-meta-sha256, composite ETag);
  only then are the intermediate and the part objects deleted.

Any verification failure exits nonzero and deletes nothing.
A final RESULT JSON line is printed.

Env: B2_KEY_ID, B2_APP_KEY (required), B2_BUCKET (default
kilambi-research).
"""
import hashlib, json, os, sys, threading, time
import urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor, as_completed

PXD = "PXD014852"
FNAME = "LFQ.msf"
URL = ("https://ftp.pride.ebi.ac.uk/pride/data/archive/2020/08/"
       "PXD014852/LFQ.msf")
EXPECTED = 53045747712
PRIDE_SHA1 = "54ba5eebd209dce3e3931677326d85f4a2f7a247"
BUCKET = os.environ.get("B2_BUCKET", "kilambi-research")
FINAL_KEY = f"meningioma/v1/pride-results/{PXD}/{FNAME}"
INTER_KEY = FINAL_KEY + ".streaming"
PARTS_PREFIX = f"meningioma/v1/pride-results/{PXD}/parts/"
PART = 32 * 1024 * 1024  # 32 MiB
NPARTS = -(-EXPECTED // PART)  # 1581
READ_CHUNK = 8 * 1024 * 1024
MAX_ATTEMPTS = 12
WORKERS = 6
BACKOFF_LADDER = [5, 10, 20, 40, 80, 120, 180, 240, 300, 300, 300]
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


def backoff(attempt):
    """Wait before retry `attempt` (1-based). The ladder sums to ~28
    minutes across 11 waits, so a read can ride out a multi-minute
    PRIDE refusal burst instead of dying inside one."""
    idx = min(attempt - 1, len(BACKOFF_LADDER) - 1)
    return BACKOFF_LADDER[idx]


def part_size(n):
    start = (n - 1) * PART
    return min(start + PART, EXPECTED) - start


def part_key(n):
    return f"{PARTS_PREFIX}part-{n:05d}"


FAILED = threading.Event()


def fetch_range(start, end, part_no):
    """Fetch bytes [start, end] inclusive from PRIDE; verify length.
    Up to MAX_ATTEMPTS tries; bails early if another part failed."""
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


def pride_head_size():
    """HEAD the source with the full retry ladder (run 48973667733
    died in 11 s on an un-retried refusal here)."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            req = urllib.request.Request(URL, method="HEAD", headers=UA)
            with urllib.request.urlopen(req, timeout=120) as r:
                return int(r.headers["Content-Length"]), \
                    r.headers.get("Accept-Ranges", "")
        except Exception as e:
            if attempt == MAX_ATTEMPTS:
                raise
            wait = backoff(attempt)
            log({"event": "head_retry", "attempt": attempt,
                 "err": str(e)[:200], "wait": wait})
            time.sleep(wait)


def put_part_object(n, data, md5):
    """Upload one part as a standalone object; verify the returned
    ETag is the part MD5. Retries on the ladder."""
    c = s3()
    key = part_key(n)
    for attempt in range(1, MAX_ATTEMPTS + 1):
        if FAILED.is_set():
            raise IOError(f"part {n}: aborted, another part failed")
        try:
            r = c.put_object(Bucket=BUCKET, Key=key, Body=data)
            etag = (r.get("ETag") or "").strip('"')
            if etag != md5:
                raise IOError(f"part object ETag {etag} != md5 {md5}")
            return etag
        except Exception as e:
            if attempt == MAX_ATTEMPTS:
                raise
            wait = backoff(attempt)
            log({"event": "part_put_retry", "part": n,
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
        elif phase == "readback":
            log({"event": "progress", "phase": phase,
                 "readback_bytes": rb,
                 "pct": round(100.0 * rb / EXPECTED, 2),
                 "elapsed_s": round(elapsed)})
        else:
            log({"event": "progress", "phase": phase,
                 "elapsed_s": round(elapsed)})


def do_part(n):
    """Fetch, hash, upload one missing part as a standalone object."""
    if FAILED.is_set():
        raise IOError(f"part {n}: aborted, another part failed")
    start = (n - 1) * PART
    end = min(start + PART, EXPECTED) - 1
    data = fetch_range(start, end, n)
    md5 = hashlib.md5(data).hexdigest()
    put_part_object(n, data, md5)
    size = end - start + 1
    del data
    PROG.part_done(size)
    return n, md5


def list_part_objects():
    """{part_no: size} for every object under the parts prefix."""
    c = s3()
    found = {}
    tok = None
    while True:
        kw = dict(Bucket=BUCKET, Prefix=PARTS_PREFIX)
        if tok:
            kw["ContinuationToken"] = tok
        r = c.list_objects_v2(**kw)
        for o in r.get("Contents", []):
            name = o["Key"][len(PARTS_PREFIX):]
            if name.startswith("part-"):
                try:
                    found[int(name[5:])] = int(o["Size"])
                except ValueError:
                    pass
        if not r.get("IsTruncated"):
            break
        tok = r["NextContinuationToken"]
    return found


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


def head_size(key):
    h = head(key)
    return int(h.get("ContentLength", 0)) if h else 0


def copy_part_with_retry(bucket, key, uid, n, source, rng, kind):
    c = s3()
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            r = c.upload_part_copy(
                Bucket=bucket, Key=key, PartNumber=n, UploadId=uid,
                CopySource=source, CopySourceRange=rng)
            return r["CopyPartResult"]["ETag"]
        except Exception as e:
            if attempt == MAX_ATTEMPTS:
                raise
            wait = backoff(attempt)
            log({"event": f"{kind}_copy_retry", "part": n,
                 "attempt": attempt, "err": str(e)[:200], "wait": wait})
            time.sleep(wait)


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

    abort_stale_mpus(FINAL_KEY)
    abort_stale_mpus(INTER_KEY)

    pt = threading.Thread(target=progress_thread, daemon=True)
    pt.start()

    # ---- FETCH (skipped when the intermediate already exists) ----
    fetch_elapsed = 0.0
    fetched_now = 0
    if head_size(INTER_KEY) == EXPECTED:
        log({"event": "intermediate_present_skip_fetch",
             "key": INTER_KEY, "size": EXPECTED})
    else:
        found = list_part_objects()
        present = {n for n, sz in found.items()
                   if 1 <= n <= NPARTS and sz == part_size(n)}
        missing = [n for n in range(1, NPARTS + 1) if n not in present]
        log({"event": "parts_inventory", "present_correct": len(present),
             "missing": len(missing)})
        for n in present:
            PROG.part_done(part_size(n))
        if missing:
            served, accept_ranges = pride_head_size()
            if served != EXPECTED:
                log({"event": "abort_size_mismatch", "served": served,
                     "expected": EXPECTED})
                return 2
            log({"event": "source_verified", "served": served,
                 "accept_ranges": accept_ranges, "parts": NPARTS,
                 "part_size": PART, "workers": WORKERS,
                 "fetching": len(missing)})
            fetch_start = time.time()
            failed_err = None
            with ThreadPoolExecutor(max_workers=WORKERS) as ex:
                futs = {ex.submit(do_part, n): n for n in missing}
                try:
                    for fut in as_completed(futs):
                        fut.result()
                        fetched_now += 1
                except Exception as e:
                    failed_err = e
                    FAILED.set()
                    for fut in futs:
                        fut.cancel()
            if failed_err is not None:
                # Landed part objects stay in the vault; a rerun
                # resumes from them. Nothing is deleted.
                log({"event": "fetch_failed_parts_kept",
                     "err": str(failed_err)[:300],
                     "fetched_this_run": fetched_now})
                return 6
            fetch_elapsed = time.time() - fetch_start
            found = list_part_objects()
            still = [n for n in range(1, NPARTS + 1)
                     if found.get(n) != part_size(n)]
            if still:
                log({"event": "fetch_incomplete_after_run",
                     "still_missing_or_wrong_size": len(still)})
                return 6
            log({"event": "all_parts_in_vault", "parts": NPARTS,
                 "fetched_this_run": fetched_now,
                 "fetch_elapsed_s": round(fetch_elapsed)})

    # ---- ASSEMBLY from vaulted parts (server-side copy) ----
    if head_size(INTER_KEY) != EXPECTED:
        PROG.phase = "assembly"
        uid = c.create_multipart_upload(
            Bucket=BUCKET, Key=INTER_KEY)["UploadId"]
        log({"event": "assembly_mpu_created", "key": INTER_KEY})
        asm_parts = {}
        try:
            for n in range(1, NPARTS + 1):
                sz = part_size(n)
                etag = copy_part_with_retry(
                    BUCKET, INTER_KEY, uid, n,
                    {"Bucket": BUCKET, "Key": part_key(n)},
                    f"bytes=0-{sz - 1}", "assembly")
                asm_parts[n] = {"ETag": etag, "PartNumber": n}
        except Exception as e:
            log({"event": "assembly_failed_parts_kept",
                 "err": str(e)[:300]})
            try:
                c.abort_multipart_upload(Bucket=BUCKET, Key=INTER_KEY,
                                         UploadId=uid)
            except Exception:
                pass
            return 8
        c.complete_multipart_upload(
            Bucket=BUCKET, Key=INTER_KEY, UploadId=uid,
            MultipartUpload={"Parts": [asm_parts[n]
                                       for n in range(1, NPARTS + 1)]})
        log({"event": "intermediate_completed", "key": INTER_KEY})
        if head_size(INTER_KEY) != EXPECTED:
            log({"event": "abort_intermediate_size_mismatch",
                 "size": head_size(INTER_KEY)})
            return 4

    # ---- VERIFICATION (separate; retries the read only) ----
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
                    # The assembled object and the parts stay in
                    # the vault; a rerun re-runs this step alone.
                    log({"event": "verification_read_failed_kept",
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
        # Nothing is deleted: the evidence stays in the vault for
        # inspection and a rerun re-verifies from the same objects.
        log({"event": "verification_mismatch_kept",
             "expected_pride_sha1": PRIDE_SHA1})
        return 3

    # ---- FINALIZE: copy INTER -> FINAL, sha256 metadata at create.
    # CopySourceRange uses the "bytes=first-last" form (the v2 bug
    # was "bytes first-last" with a space, rejected by B2). ----
    PROG.phase = "finalize"
    inter_etag = (head(INTER_KEY).get("ETag") or "").strip('"')
    cuid = c.create_multipart_upload(
        Bucket=BUCKET, Key=FINAL_KEY,
        Metadata={"sha256": sha256_hex})["UploadId"]
    copy_parts = {}
    try:
        for n in range(1, NPARTS + 1):
            start = (n - 1) * PART
            end = min(start + PART, EXPECTED) - 1
            etag = copy_part_with_retry(
                BUCKET, FINAL_KEY, cuid, n,
                {"Bucket": BUCKET, "Key": INTER_KEY},
                f"bytes={start}-{end}", "finalize")
            copy_parts[n] = {"ETag": etag, "PartNumber": n}
    except Exception as e:
        log({"event": "finalize_copy_failed_kept",
             "err": str(e)[:300]})
        try:
            c.abort_multipart_upload(Bucket=BUCKET, Key=FINAL_KEY,
                                     UploadId=cuid)
        except Exception:
            pass
        return 9
    c.complete_multipart_upload(
        Bucket=BUCKET, Key=FINAL_KEY, UploadId=cuid,
        MultipartUpload={"Parts": [copy_parts[n]
                                   for n in range(1, NPARTS + 1)]})
    log({"event": "copy_complete", "key": FINAL_KEY})

    h = head(FINAL_KEY)
    size = int(h.get("ContentLength", 0)) if h else 0
    meta = h.get("Metadata", {}).get("sha256") if h else None
    etag = (h.get("ETag") or "").strip('"') if h else None
    ok = (size == EXPECTED and meta == sha256_hex
          and etag == inter_etag)
    log({"event": "final_head", "size": size, "sha256_meta": meta,
         "sha256_matches": meta == sha256_hex, "etag": etag,
         "etag_matches_intermediate": etag == inter_etag,
         "verified": ok})
    if not ok:
        return 5

    # ---- CLEANUP, only after the final object is verified ----
    c.delete_object(Bucket=BUCKET, Key=INTER_KEY)
    deleted = 0
    keys = [part_key(n) for n in range(1, NPARTS + 1)]
    for i in range(0, len(keys), 1000):
        batch = keys[i:i + 1000]
        c.delete_objects(
            Bucket=BUCKET,
            Delete={"Objects": [{"Key": k} for k in batch],
                    "Quiet": True})
        deleted += len(batch)
    log({"event": "cleanup_done", "intermediate_deleted": True,
         "part_objects_deleted": deleted})

    elapsed = time.time() - run_start
    result = {"status": "vaulted", "project": PXD, "file": FNAME,
              "key": FINAL_KEY, "bucket": BUCKET, "bytes": EXPECTED,
              "sha256": sha256_hex, "sha1": sha1_hex,
              "pride_published_sha1": PRIDE_SHA1,
              "sha1_matches_pride": sha1_ok, "etag": etag,
              "parts": NPARTS, "workers": WORKERS,
              "fetched_this_run": fetched_now,
              "elapsed_s": round(elapsed),
              "method": "GitHub Actions v3 resumable: 32 MiB parts "
                        "as standalone B2 objects under parts/ "
                        "(resumed across runs), assembled server-"
                        "side from vaulted parts, verified by a "
                        "separate B2 read-back SHA-1 vs PRIDE "
                        "published SHA-1, finalized by server-side "
                        "multipart copy with sha256 metadata; parts "
                        "and intermediate deleted only after the "
                        "final object HEAD-verified",
              "completed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                            time.gmtime())}
    print("RESULT " + json.dumps(result), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
