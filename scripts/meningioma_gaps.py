#!/usr/bin/env python3
"""Meningioma gaps pass (2026-12-06): land the two items that have never
landed real data, with content validation the earlier passes lacked.

Item 1 - CORUM. Three earlier attempts vaulted or fetched HTML instead of
data (the topup-era key topup/complexes/corum/allComplexes.txt.zip holds a
423-byte web-app shell; the patch and completion passes failed on the
same host). Routes, in order:
  a. the classic release ZIP at mips.helmholtz-muenchen.de/corum/download/
     allComplexes.txt.zip (https, then http), guarded by ZIP magic AND an
     inner-content check: the archive must contain a .txt member whose
     header line carries the CORUM column names;
  b. the CORUM FastAPI current-file endpoint (the API the current website
     itself uses), file_id=complete then file_id=human, plain text,
     header-checked;
  c. the Zenodo mirror of CORUM 5.1 (record 17419058, corum_allComplexes
     .txt), header-checked.
A landed ZIP is vaulted at BOTH the completion key and the topup key, so
the fake topup object is overwritten with real data. A landed text file
is vaulted as allComplexes.txt at both prefixes.

Item 2 - CCDS sequence FASTAs. Earlier passes 404'd because they used
filenames that do not exist (CCDS_protein.current.fasta.gz). The live
directory listing at ftp.ncbi.nlm.nih.gov/pub/CCDS/current_human/
(verified 2026-12-06) carries CCDS_protein.current.faa.gz and
CCDS_nucleotide.current.fna.gz. Both are gzip-checked and their
decompressed head must start with a FASTA '>' record.

Vault prefix: meningioma/v1/completion/ (plus the CORUM topup overwrite).
Manifest: meningioma/v1/completion/manifests/gaps_manifest.json
Secrets come from the environment only (B2_KEY_ID / B2_APP_KEY).
"""
import gzip
import hashlib
import io
import json
import os
import re
import time
import urllib.request, urllib.error
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
OUT = os.path.join(os.getcwd(), "vault_gaps")
COMPLETION = "meningioma/v1/completion"
UA = {"User-Agent": "meningioma-research/1.0 (kilambi research data acquisition)"}
BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/126.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/zip,*/*",
}
manifest = []
_s3 = None


def s3client():
    global _s3
    if _s3 is None and os.environ.get("B2_KEY_ID"):
        import boto3
        _s3 = boto3.client("s3", endpoint_url="https://s3.us-east-005.backblazeb2.com",
                           aws_access_key_id=os.environ["B2_KEY_ID"],
                           aws_secret_access_key=os.environ["B2_APP_KEY"])
    return _s3


def get(url, binary=False, timeout=300, data=None, headers=None):
    for i in range(5):
        try:
            req = urllib.request.Request(url, data=data, headers={**UA, **(headers or {})})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read() if binary else r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code == 429 and i < 4:
                time.sleep(20 * (i + 1))
                continue
            if 500 <= e.code < 600 and i < 4:
                time.sleep(min(120, 15 * (2 ** i)))
                continue
            raise


def save(key, content, source, url, note=""):
    if isinstance(content, str):
        content = content.encode()
    rel = key[len("meningioma/v1/"):] if key.startswith("meningioma/v1/") else key
    path = os.path.join(OUT, rel)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(content)
    sha = hashlib.sha256(content).hexdigest()
    entry = {"key": key, "source": source, "url": url, "bytes": len(content),
             "sha256": sha, "note": note,
             "retrieved_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    c = s3client()
    if c is not None:
        try:
            c.put_object(Bucket=os.environ.get("B2_BUCKET", "kilambi-research"),
                         Key=key, Body=content, Metadata={"sha256": sha})
            head = c.head_object(Bucket=os.environ.get("B2_BUCKET", "kilambi-research"), Key=key)
            entry["b2_verified"] = head["Metadata"].get("sha256") == sha
            print("b2 ok", key, entry["b2_verified"], flush=True)
        except Exception as e:
            entry["b2_verified"] = False
            entry["b2_error"] = f"{type(e).__name__}: {e}"[:300]
            print("b2 FAILED", key, e, flush=True)
    manifest.append(entry)
    print("saved", key, len(content), flush=True)
    return entry


def fail(label, err, note=""):
    manifest.append({"key": None, "source": label, "status": "FAILED",
                     "error": f"{type(err).__name__}: {err}"[:400], "note": note,
                     "retrieved_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})
    print("FAILED", label, err, flush=True)


def attempt(fn, label):
    try:
        fn()
    except Exception as e:
        fail(label, e)


# ---------------------------------------------------------------- CORUM
CORUM_KEYS_ZIP = [f"{COMPLETION}/complexes/corum/allComplexes.txt.zip",
                  "meningioma/v1/topup/complexes/corum/allComplexes.txt.zip"]
CORUM_KEYS_TXT = [f"{COMPLETION}/complexes/corum/allComplexes.txt",
                  "meningioma/v1/topup/complexes/corum/allComplexes.txt"]


def corum_header_ok(text_head):
    """Accept both CORUM header spellings: the classic allComplexes.txt
    header (ComplexName, with a subunits column) and the current
    FastAPI / Zenodo snake_case header (complex_id, complex_name,
    synonyms, organism, ...). The first gaps run downloaded the real
    table three times and rejected it on the classic spelling alone."""
    low = text_head.lower()
    if "complexname" in low.replace("_", "") and "subunits" in low:
        return True
    return "complex_id" in low and "complex_name" in low and "organism" in low


def corum_zip_ok(raw):
    if raw[:2] != b"PK":
        return False
    try:
        zf = zipfile.ZipFile(io.BytesIO(raw))
        for name in zf.namelist():
            if name.lower().endswith(".txt"):
                with zf.open(name) as fh:
                    head = fh.read(4096).decode("utf-8", "replace")
                if corum_header_ok(head):
                    return True
        return False
    except Exception:
        return False


def corum():
    zip_urls = ["https://mips.helmholtz-muenchen.de/corum/download/allComplexes.txt.zip",
                "http://mips.helmholtz-muenchen.de/corum/download/allComplexes.txt.zip"]
    for url in zip_urls:
        try:
            raw = get(url, binary=True, timeout=1800, headers=BROWSER_HEADERS)
            if not corum_zip_ok(raw):
                raise ValueError(f"response failed the CORUM content check "
                                 f"({len(raw)} bytes, first bytes {raw[:40]!r})")
            for key in CORUM_KEYS_ZIP:
                save(key, raw, "CORUM (gaps pass)", url,
                     note="Real CORUM release ZIP, content-validated. The topup key "
                          "previously held a 423-byte HTML shell; overwritten.")
            return
        except Exception as e:
            print("corum zip attempt failed", url, e, flush=True)
    text_routes = [
        ("https://mips.helmholtz-muenchen.de/fastapi-corum/public/file/download_current_file?file_id=complete&file_format=txt",
         "CORUM FastAPI current file (complete)"),
        ("https://mips.helmholtz-muenchen.de/fastapi-corum/public/file/download_current_file?file_id=human&file_format=txt",
         "CORUM FastAPI current file (human)"),
        ("https://zenodo.org/api/records/17419058/files/corum_allComplexes.txt/content",
         "CORUM 5.1 Zenodo mirror"),
    ]
    for url, label in text_routes:
        try:
            raw = get(url, binary=True, timeout=1800, headers=BROWSER_HEADERS)
            head = raw[:4096].decode("utf-8", "replace")
            if not corum_header_ok(head):
                raise ValueError(f"response failed the CORUM header check "
                                 f"({len(raw)} bytes, first bytes {raw[:40]!r})")
            for key in CORUM_KEYS_TXT:
                save(key, raw, label + " (gaps pass)", url,
                     note="Real CORUM complexes table (plain text route), header-validated.")
            return
        except Exception as e:
            print("corum text attempt failed", url, e, flush=True)
    raise ValueError("CORUM failed on every route (zip, FastAPI, Zenodo)")


# ---------------------------------------------------------------- CCDS
CCDS_DIR = "https://ftp.ncbi.nlm.nih.gov/pub/CCDS/current_human/"
CCDS_FILES = ["CCDS_protein.current.faa.gz", "CCDS_nucleotide.current.fna.gz"]


def fasta_gz_ok(raw):
    if raw[:2] != b"\x1f\x8b":
        return False
    try:
        head = gzip.decompress(raw[:200000])[:200] if len(raw) > 200000 else gzip.decompress(raw)[:200]
    except Exception:
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(raw)) as gz:
                head = gz.read(200)
        except Exception:
            return False
    return head.startswith(b">")


def ccds():
    landed = []
    for fn_ in CCDS_FILES:
        url = CCDS_DIR + fn_
        raw = get(url, binary=True, timeout=1800)
        if not fasta_gz_ok(raw):
            raise ValueError(f"{fn_} failed the gzip/FASTA check ({len(raw)} bytes)")
        save(f"{COMPLETION}/sequences/ccds/{fn_}", raw, "CCDS (gaps pass)", url,
             note="Real filename from the live current_human directory listing "
                  "(verified 2026-12-06); earlier passes used a non-existent "
                  ".fasta.gz name and 404'd.")
        landed.append(fn_)
    print("ccds landed", landed, flush=True)


def main():
    os.makedirs(OUT, exist_ok=True)
    attempt(corum, "Gaps CORUM")
    attempt(ccds, "Gaps CCDS")

    os.makedirs(os.path.join(ROOT, "manifests"), exist_ok=True)
    mpath = os.path.join(ROOT, "manifests", "gaps_manifest.json")
    with open(mpath, "w") as f:
        json.dump({"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   "items": manifest}, f, indent=1)
    c = s3client()
    if c is not None:
        body = open(mpath, "rb").read()
        c.put_object(Bucket=os.environ.get("B2_BUCKET", "kilambi-research"),
                     Key=f"{COMPLETION}/manifests/gaps_manifest.json", Body=body,
                     Metadata={"sha256": hashlib.sha256(body).hexdigest()})
        print("gaps manifest uploaded to B2", flush=True)
    ok = sum(1 for e in manifest if e.get("key"))
    bad = sum(1 for e in manifest if e.get("status") in ("FAILED", "SKIPPED"))
    print(f"DONE items={ok} failed_or_skipped={bad}", flush=True)


if __name__ == "__main__":
    main()
