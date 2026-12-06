#!/usr/bin/env python3
"""Meningioma PRIDE top-up pass (2026-12-06, Arvin's decision).

Completes the meningioma-pride pass (run 47622693410) in two parts:

1. RETRY the 45 result files whose downloads failed in the first pass
   (all "urlopen error [Errno 111] Connection refused"; itemised in
   hidden_files/pride-verify-2026-12-06.md). Each project is re-listed
   through the PRIDE API and only the named files are downloaded.
2. PROCESS the 13 projects the first pass skipped when its 20 GB
   safety cap was reached (PXD014855 first, whose single selected file
   is the 8.85 GB CPD22CELLLINE.msf, then the 12 never listed). Arvin
   approved all 13 including the .msf, so this pass has NO size cap.
   The same selection rules as the main pass apply (processed results
   only; RAW category and spectra/peak formats always excluded).

Safety properties:
- A file already in the vault at the API-listed size is skipped and
  recorded ALREADY_PRESENT, so a re-dispatch resumes where a timed-out
  run stopped instead of re-downloading.
- save() writes a local copy before upload; this pass deletes the local
  copy after each verified save so runner disk stays flat.
- The manifest goes to its own key,
  meningioma/v1/pride-results/manifests/pride_topup_manifest.json; the
  first pass's pride_manifest.json is never overwritten.

Reuses the main pass's machinery by importing meningioma_pride.
"""
import hashlib
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import meningioma_pride as mp

RETRY = {
    "PXD032108": [
        "HF2_8561_YLE_105131_201218-calib_ProteinGroups.tsv",
        "HF2_8561_YLE_100070_201218_181225133343-calib_QuantifiedPeaks.tsv",
        "HF2_8561_YLE_7802-09_1-6_201218-calib_ProteinGroups.tsv",
        "HF2_8561_YLE_102465_201218-calib_PSMs.psmtsv",
        "HF2_8561_YLE_22954-11_1-2_201218-calib_QuantifiedPeaks.tsv",
        "HF2_8561_YLE_20336-14_1-3_201218-calib_QuantifiedPeaks.tsv",
        "HF2_8561_YLE_8257-08_4_201218-calib_QuantifiedPeaks.tsv",
        "HF2_8561_YLE_9554-13_1-1_201218-calib_QuantifiedPeaks.tsv",
        "HF2_8561_YLE_102465_201218-calib_Peptides.psmtsv",
        "HF2_8561_YLE_22954-11_1-2_201218-calib_ProteinGroups.tsv",
        "HF2_8561_YLE_105075_201218-calib_PSMsFormattedForPercolator.tab",
        "HF2_8561_YLE_9554-13_1-3_201218-calib_PSMs.psmtsv",
        "HF2_8561_YLE_100070_201218_181225133343-calib_PSMsFormattedForPercolator.tab",
        "HF2_8561_YLE_100343_201218-calib_PSMsFormattedForPercolator.tab",
        "HF2_8561_YLE_8257-08_6_201218_181225193752-calib_QuantifiedPeaks.tsv",
        "HF2_8561_YLE_100070_201218_181225133343-calib_PSMs.psmtsv",
        "HF2_8561_YLE_10136-13_1-5_201218_181225103139-calib_Peptides.psmtsv",
        "HF2_8561_YLE_107017_201218-calib_PSMsFormattedForPercolator.tab",
        "HF2_8561_YLE_8257-08_4_201218-calib_Peptides.psmtsv",
        "HF2_8561_YLE_105075_201218-calib_Peptides.psmtsv",
        "HF2_8561_YLE_107017_201218-calib.mzID.gz",
        "HF2_8561_YLE_7082-09_1-4_201218-calib_Peptides.psmtsv",
        "HF2_8561_YLE_19745-08_4_201218-calib.mzID.gz",
        "HF2_8561_YLE_22954-11_1-2_201218-calib_Peptides.psmtsv",
        "HF2_8561_YLE_100343_201218-calib_ProteinGroups.tsv",
        "HF2_8561_YLE_9554-13_1-3_201218-calib_PSMsFormattedForPercolator.tab",
        "HF2_8561_YLE_19819-09_1-5_201218-calib_ProteinGroups.tsv",
    ],
    "PXD015979": [
        "QE-004211_Renata_12-B.sqt",
        "QE-004190_Renata_5-B.sqt",
        "QE-004208_Renata_11-B-2.sqt",
        "7.sepr",
        "8.sepr",
        "MyPatternLabProject-TechnicalReplicate.plp",
        "1.sepr",
        "4.sepr",
        "QE-004178_Renata_1-B.sqt",
        "11.sepr",
        "5.sepr",
        "QE-004202_Renata_9-B.sqt",
        "QE-004196_Renata_7-B-2.sqt",
    ],
    "PXD058651": [
        "experimentalDesignTemplate.txt",
        "modPeptides.ind",
    ],
    "PXD021188": [
        "txt_virotrap.zip",
        "txt_TRAF7OE.zip",
    ],
    "PXD049472": [
        "PXD049472_community_annotated.sdrf.tsv",
    ],
}

SKIPPED13 = [
    "PXD014855", "PXD014852", "PXD014823", "PXD012923", "PXD012308",
    "PXD012017", "PXD010025", "PXD009925", "PXD006939", "PXD007044",
    "PXD007125", "PXD007073", "PXD000589",
]

BUCKET = os.environ.get("B2_BUCKET", "kilambi-research")


def already_vaulted(key, api_size):
    """True when the vault already holds this key at the API-listed size
    (or at any size when the API gives none)."""
    c = mp.s3client()
    if c is None:
        return False
    try:
        head = c.head_object(Bucket=BUCKET, Key=key)
    except Exception:
        return False
    if api_size is None:
        return True
    return head.get("ContentLength") == api_size


def fetch_and_save(pxd, f, note_prefix):
    name = str(f.get("fileName") or "")
    key = f"{mp.PRIDE_PREFIX}/{pxd}/{name}"
    size = f.get("fileSizeBytes")
    if already_vaulted(key, size):
        mp.record(f"PRIDE topup file:{pxd}/{name}", "ALREADY_PRESENT",
                  note=f"{note_prefix}: already in the vault at the API-listed "
                       f"size; not re-downloaded")
        return "present"
    url = mp.pride_download_url(f)
    if not url:
        mp.fail(f"PRIDE topup file:{pxd}/{name}",
                ValueError("no public download location in API record"))
        return "failed"
    try:
        raw = mp.get(url, binary=True, timeout=1800)
        mp.save(key, raw, f"PRIDE topup:{pxd}", url,
                note=f"{note_prefix}; API category "
                     f"{mp.pride_file_category(f) or '?'}, API size {size}")
        # save() keeps a local copy under OUT; drop it so disk stays flat.
        rel = key[len("meningioma/v1/"):]
        try:
            os.remove(os.path.join(mp.OUT, rel))
        except OSError:
            pass
        return "vaulted"
    except Exception as e:
        mp.fail(f"PRIDE topup file:{pxd}/{name}", e)
        return "failed"


def retry_failed():
    for pxd, names in RETRY.items():
        def one(pxd=pxd, names=names):
            files = mp.pride_project_files(pxd)
            by_name = {str(f.get("fileName") or ""): f for f in files}
            got = {"vaulted": 0, "present": 0, "failed": 0}
            for name in names:
                f = by_name.get(name)
                if f is None:
                    mp.fail(f"PRIDE topup file:{pxd}/{name}",
                            ValueError("not in the project's current API listing"))
                    got["failed"] += 1
                    continue
                got[fetch_and_save(pxd, f, "topup retry of a first-pass "
                                          "download failure")] += 1
                time.sleep(0.2)
            mp.record(f"PRIDE topup retry:{pxd}", "OK",
                      note=f"topup: {len(names)} first-pass failures retried; "
                           f"{got['vaulted']} vaulted, {got['present']} already "
                           f"present, {got['failed']} still failed")
        mp.attempt(one, f"PRIDE topup retry:{pxd}")
        time.sleep(0.3)


def process_skipped():
    total = 0
    for pxd in SKIPPED13:
        def one(pxd=pxd):
            nonlocal total
            files = mp.pride_project_files(pxd)
            selected, excluded = [], []
            for f in files:
                ok, _reason = mp.pride_select(f)
                (selected if ok else excluded).append(f)
            sel_bytes = sum((f.get("fileSizeBytes") or 0) for f in selected)
            exc_bytes = sum((f.get("fileSizeBytes") or 0) for f in excluded)
            got = {"vaulted": 0, "present": 0, "failed": 0}
            for f in selected:
                r = fetch_and_save(pxd, f, "topup: project skipped by the "
                                           "first pass's 20 GB cap; no cap "
                                           "in this pass (Arvin approved all "
                                           "13 including the 8.85 GB .msf)")
                got[r] += 1
                if r == "vaulted":
                    total += f.get("fileSizeBytes") or 0
                time.sleep(0.2)
            mp.record(f"PRIDE topup project:{pxd}", "OK",
                      note=f"topup: {len(files)} files in API listing; "
                           f"{got['vaulted']} vaulted, {got['present']} already "
                           f"present, {got['failed']} failed; raw and spectra "
                           f"excluded by rule, never downloaded",
                      selected_files=len(selected), selected_bytes=sel_bytes,
                      excluded_files=len(excluded), excluded_bytes=exc_bytes)
        mp.attempt(one, f"PRIDE topup project:{pxd}")
        time.sleep(0.3)
    print(f"topup skipped-projects vaulted bytes (API sizes): {total}", flush=True)


def main():
    os.makedirs(mp.OUT, exist_ok=True)
    retry_failed()
    process_skipped()

    root = os.path.dirname(HERE)
    os.makedirs(os.path.join(root, "manifests"), exist_ok=True)
    mpath = os.path.join(root, "manifests", "pride_topup_manifest.json")
    with open(mpath, "w") as f:
        json.dump({"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   "items": mp.manifest}, f, indent=1)
    c = mp.s3client()
    if c is not None:
        body = open(mpath, "rb").read()
        c.put_object(Bucket=BUCKET,
                     Key=f"{mp.PRIDE_PREFIX}/manifests/pride_topup_manifest.json",
                     Body=body,
                     Metadata={"sha256": hashlib.sha256(body).hexdigest()})
        print("pride topup manifest uploaded to B2", flush=True)
    ok = sum(1 for e in mp.manifest if e.get("key"))
    bad = sum(1 for e in mp.manifest if e.get("status") in ("FAILED", "SKIPPED"))
    print(f"DONE items={ok} failed_or_skipped={bad}", flush=True)


if __name__ == "__main__":
    main()
