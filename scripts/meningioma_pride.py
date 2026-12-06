#!/usr/bin/env python3
"""Meningioma PRIDE-results + corrected-isoforms pass. Runs OFF-VM
(GitHub Actions) only.

Approved by Arvin 2026-12-06: pull the PRIDE meningioma proteomics
PROCESSED RESULT files only (explicitly NOT the 1,072 raw instrument
files, ~1.3 TB, and not the converted spectra peak files), and re-pull
TRUE UniProt isoform sequences, correcting the patch's verified defect.

Same vault contract as the fetch / top-up / patch / completion scripts:
upload-as-you-go to s3://kilambi-research, SHA-256 in object metadata,
HEAD-verified per file, one manifest JSON vaulted at the end, failures
recorded in the manifest and never fatal.
Manifest: meningioma/v1/pride-results/manifests/pride_manifest.json
Env: B2_KEY_ID, B2_APP_KEY, B2_BUCKET (default kilambi-research).

Item 1 - PRIDE processed results (prefix meningioma/v1/pride-results/):
 the 26 meningioma project accessions from the vaulted inventory
 (meningioma/v1/topup/proteomics/pride/meningioma_projects.json) are
 embedded below. For each project the PRIDE Archive REST API v2 files
 endpoint is paginated in full to get every file's name, category and
 fileSizeBytes. SELECTION: file category RESULT, SEARCH or OTHER, plus
 any file named *.txt/.tsv/.csv/.mzid/.xml/.json under 200 MB.
 EXCLUSION (always wins): category RAW, every .raw file, and all
 spectra/peak formats (.mzml, .mzxml, .mgf, .pkl, .d, .wiff, .scan).
 Selected files are downloaded from their public FTP locations (FTP URL
 rewritten to the equivalent HTTPS URL on ftp.pride.ebi.ac.uk) and
 vaulted under pride-results/<PXD>/<filename>. Per-project selected /
 excluded counts and bytes are recorded in the manifest. Safety cap:
 if the cumulative selected bytes plus a project's selected bytes would
 exceed 20 GB (env PRIDE_RESULTS_CAP_GB), that project and all later
 ones are skipped, the cap hit is recorded, and the pass finishes
 cleanly with what is vaulted.

Item 2 - true isoforms, corrected (prefix meningioma/v1/isoforms/):
 the patch's item-10 files each hold ONE sequence identical to the
 canonical protein. Root cause: the patch requested
 uniprotkb/<acc>.fasta?includeIsoform=true, but the per-entry FASTA
 endpoint does not honour includeIsoform - it returns the canonical
 (displayed) sequence only. includeIsoform IS honoured by the search /
 stream endpoints, so this pass uses
   rest.uniprot.org/uniprotkb/stream?query=accession:<acc>
       &format=fasta&includeIsoform=true
 and splits the response per FASTA header accession (isoforms carry
 accessions like P04637-2). One file per isoform is vaulted as
 isoforms/<SYM>_<ISOACC>.fasta. If the stream still returns only the
 canonical sequence while the entry JSON's ALTERNATIVE PRODUCTS comment
 annotates further isoforms, each annotated isoform accession is
 fetched individually (isoform accessions are directly addressable at
 uniprotkb/<isoacc>.fasta) before any conclusion is recorded.
 Sanity rule: a gene whose full response is the canonical sequence alone
 is recorded as single-isoform CONFIRMED (annotated count 1) or as a
 DISCREPANCY (annotated count > 1), never silently. If the panel-wide
 result is again all-canonical, a PANEL_WARNING entry is added to the
 manifest summary so the defect cannot repeat unnoticed.
"""
import hashlib, json, os, re, time, urllib.parse
import urllib.request, urllib.error

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
OUT = os.path.join(os.getcwd(), "vault_pride")
PANEL = os.path.join(HERE, "meningioma_panel.tsv")
PREFIX = "meningioma/v1"
PRIDE_PREFIX = "meningioma/v1/pride-results"
ISO_PREFIX = "meningioma/v1/isoforms"
UA = {"User-Agent": "meningioma-research/1.0 (kilambi research data acquisition)"}
manifest = []
_s3 = None

# Item 1: the 26 meningioma PRIDE projects, in vaulted-inventory order
# (meningioma/v1/topup/proteomics/pride/meningioma_projects.json).
PRIDE_ACCESSIONS = [
    "PXD071919", "PXD068581", "PXD060730", "PXD058651", "PXD058653",
    "PXD053578", "PXD049472", "PXD046258", "PXD034773", "PXD032108",
    "PXD021188", "PXD015979", "PXD014853", "PXD014855", "PXD014852",
    "PXD014823", "PXD012923", "PXD012308", "PXD012017", "PXD010025",
    "PXD009925", "PXD006939", "PXD007044", "PXD007125", "PXD007073",
    "PXD000589",
]
PRIDE_SELECT_CATEGORIES = {"RESULT", "SEARCH", "OTHER"}
PRIDE_RESULT_EXTS = (".txt", ".tsv", ".csv", ".mzid", ".xml", ".json")
PRIDE_NAME_RULE_MAX = 200 * 1024 * 1024          # 200 MB, name-based rule
PRIDE_CAP_BYTES = int(float(os.environ.get("PRIDE_RESULTS_CAP_GB", "20")) * 1e9)
SPECTRA_EXTS = (".raw", ".mzml", ".mzxml", ".mgf", ".pkl", ".d", ".wiff", ".scan")

# Item 2: gene -> CORRECT UniProt accession (audit-verified; same override
# map as meningioma_patch.py - the original first-hit rule is what
# poisoned SMO/BAP1/TRAF2).
FIXED_ACCESSIONS = {"SMO": "Q99835", "BAP1": "Q92560", "TRAF2": "Q12933"}


def s3client():
    global _s3
    if _s3 is None and os.environ.get("B2_KEY_ID"):
        import boto3
        _s3 = boto3.client("s3", endpoint_url="https://s3.us-east-005.backblazeb2.com",
                           aws_access_key_id=os.environ["B2_KEY_ID"],
                           aws_secret_access_key=os.environ["B2_APP_KEY"])
    return _s3


def genes():
    seen, rows = set(), []
    with open(PANEL) as f:
        next(f)
        for line in f:
            if line.strip():
                sym = line.split("\t")[0].strip()
                if sym not in seen:
                    seen.add(sym)
                    rows.append(sym)
    return rows


def get(url, binary=False, timeout=300, data=None, headers=None):
    """Same contract as the completion script: retries on 429 and on 5xx
    with exponential backoff."""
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
    """Vault content at an explicit full key, HEAD-verified."""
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


def record(source, status, note="", **extra):
    entry = {"key": None, "source": source, "status": status, "note": note,
             "retrieved_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    entry.update(extra)
    manifest.append(entry)
    print(status, source, note, flush=True)
    return entry


def attempt(fn, label):
    try:
        fn()
    except Exception as e:
        fail(label, e)


def resolve_accession(sym):
    """Exact gene-name match from the UniProt search response (the audit's
    fix, copied from meningioma_patch.py)."""
    if sym in FIXED_ACCESSIONS:
        return FIXED_ACCESSIONS[sym]
    q = urllib.parse.quote(f"gene_exact:{sym} AND organism_id:9606 AND reviewed:true")
    j = json.loads(get(f"https://rest.uniprot.org/uniprotkb/search?query={q}&format=json&size=5"))
    for r in j.get("results", []):
        gname = ((r.get("genes") or [{}])[0].get("geneName") or {}).get("value")
        if gname == sym:
            return r["primaryAccession"]
    if j.get("results"):
        return j["results"][0]["primaryAccession"]
    return None


# ---------------------------------------------------------------- item 1
def pride_file_category(f):
    fc = f.get("fileCategory") or {}
    if isinstance(fc, dict):
        return str(fc.get("value") or fc.get("name") or "").strip().upper()
    return str(fc).strip().upper()


def pride_download_url(f):
    """Public download URL for a PRIDE file: prefer an FTP/HTTPS location
    from publicFileLocations (FTP rewritten to the equivalent HTTPS URL
    on ftp.pride.ebi.ac.uk); fall back to deriving the HTTPS path from an
    Aspera location."""
    locs = f.get("publicFileLocations") or []
    for loc in locs:
        if not isinstance(loc, dict):
            continue
        name = str(loc.get("name") or "")
        val = str(loc.get("value") or "")
        if val.startswith("https://"):
            return val
        if val.startswith("ftp://") and "FTP" in name:
            return "https://" + val[len("ftp://"):]
    for loc in locs:
        if not isinstance(loc, dict):
            continue
        val = str(loc.get("value") or "")
        if val.startswith("ftp://"):
            return "https://" + val[len("ftp://"):]
    for loc in locs:
        if not isinstance(loc, dict):
            continue
        val = str(loc.get("value") or "")
        if "fasp.ebi.ac.uk:" in val:  # Aspera: user@host:path
            return "https://ftp.pride.ebi.ac.uk/" + val.split(":", 1)[1].lstrip("/")
    return None


def pride_project_files(pxd):
    """Paginate the PRIDE Archive REST API v2 files endpoint in full."""
    files, page = [], 0
    while page < 200:
        url = (f"https://www.ebi.ac.uk/pride/ws/archive/v2/projects/{pxd}/files"
               f"?pageSize=100&page={page}")
        j = json.loads(get(url, timeout=600))
        if isinstance(j, dict):
            batch = None
            for k in ("_embedded", "list", "files"):
                v = j.get(k)
                if isinstance(v, list):
                    batch = v
                    break
                if isinstance(v, dict):
                    for vv in v.values():
                        if isinstance(vv, list):
                            batch = vv
                            break
                if batch is not None:
                    break
            if batch is None:
                batch = []
        else:
            batch = j
        if not batch:
            break
        files += batch
        if len(batch) < 100:
            break
        page += 1
        time.sleep(0.3)
    return files


def pride_select(f):
    """(selected, reason). Exclusions always win over selection."""
    name = str(f.get("fileName") or "")
    lname = name.lower()
    cat = pride_file_category(f)
    size = f.get("fileSizeBytes")
    if cat == "RAW":
        return False, "category RAW"
    if lname.endswith(SPECTRA_EXTS):
        return False, "spectra/peak format"
    if cat in PRIDE_SELECT_CATEGORIES:
        return True, f"category {cat}"
    if lname.endswith(PRIDE_RESULT_EXTS):
        if size is not None and size < PRIDE_NAME_RULE_MAX:
            return True, "result filename under 200 MB"
        return False, "result filename but size unknown or >= 200 MB"
    return False, f"category {cat or '?'} not selected"


def pride_results():
    total_vaulted_bytes = 0
    cap_hit = False
    for pxd in PRIDE_ACCESSIONS:
        if cap_hit:
            record(f"PRIDE results:{pxd}", "SKIPPED",
                   note="item 1: 20 GB safety cap already reached by earlier "
                        "projects; project not processed")
            continue

        def one(pxd=pxd):
            nonlocal total_vaulted_bytes, cap_hit
            files = pride_project_files(pxd)
            selected, excluded = [], []
            for f in files:
                ok, _reason = pride_select(f)
                (selected if ok else excluded).append(f)
            sel_bytes = sum((f.get("fileSizeBytes") or 0) for f in selected)
            exc_bytes = sum((f.get("fileSizeBytes") or 0) for f in excluded)
            if total_vaulted_bytes + sel_bytes > PRIDE_CAP_BYTES:
                cap_hit = True
                record(f"PRIDE results:{pxd}", "SKIPPED",
                       note=f"item 1: safety cap hit - cumulative selected bytes "
                            f"{total_vaulted_bytes} + this project's {sel_bytes} would "
                            f"exceed the {PRIDE_CAP_BYTES} byte cap; project skipped "
                            f"whole, and all later projects are skipped too",
                       selected_files=len(selected), selected_bytes=sel_bytes,
                       excluded_files=len(excluded), excluded_bytes=exc_bytes)
                return
            vaulted, failed_dl = 0, 0
            for f in selected:
                name = str(f.get("fileName") or "")
                url = pride_download_url(f)
                if not url:
                    failed_dl += 1
                    fail(f"PRIDE results file:{pxd}/{name}",
                         ValueError("no public download location in API record"))
                    continue
                try:
                    raw = get(url, binary=True, timeout=1800)
                    save(f"{PRIDE_PREFIX}/{pxd}/{name}", raw,
                         f"PRIDE results:{pxd}", url,
                         note="item 1: processed result file only (raw instrument "
                              "files and spectra/peak files excluded by rule); "
                              f"API category {pride_file_category(f) or '?'}, "
                              f"API size {f.get('fileSizeBytes')}")
                    vaulted += 1
                    total_vaulted_bytes += len(raw)
                except Exception as e:
                    failed_dl += 1
                    fail(f"PRIDE results file:{pxd}/{name}", e)
                time.sleep(0.2)
            record(f"PRIDE results:{pxd}", "OK",
                   note=f"item 1: {len(files)} files in API listing; "
                        f"{vaulted} result files vaulted, {failed_dl} downloads "
                        f"failed (recorded above); raw and spectra files excluded "
                        f"by rule, never downloaded",
                   selected_files=len(selected), selected_bytes=sel_bytes,
                   excluded_files=len(excluded), excluded_bytes=exc_bytes)
        attempt(one, f"PRIDE results:{pxd}")
        time.sleep(0.3)
    print(f"pride results: total vaulted bytes {total_vaulted_bytes}, cap_hit={cap_hit}",
          flush=True)


# ---------------------------------------------------------------- item 2
def parse_fasta(text):
    entries, cur = [], None
    for line in text.splitlines():
        if line.startswith(">"):
            if cur:
                entries.append(cur)
            cur = [line, []]
        elif cur is not None:
            cur[1].append(line)
    if cur:
        entries.append(cur)
    out = []
    for head, seq in entries:
        m = re.search(r"\|([A-Z0-9\-]+)\|", head)
        out.append((m.group(1) if m else None, head, "\n".join(seq)))
    return out


def annotated_isoforms(acc):
    """UniProt-annotated isoform accessions for an entry, from the entry
    JSON's ALTERNATIVE PRODUCTS comment. Returns (count, [isoformIds]);
    count is 1 and the list empty when the entry annotates no alternative
    products. Returns (None, []) when the entry JSON cannot be read."""
    try:
        j = json.loads(get(f"https://rest.uniprot.org/uniprotkb/{acc}.json"))
    except Exception as e:
        print("annotated isoform lookup failed", acc, e, flush=True)
        return None, []
    ids = []
    for c in j.get("comments", []):
        if c.get("commentType") == "ALTERNATIVE PRODUCTS":
            for iso in c.get("isoforms", []):
                for iid in iso.get("isoformIds", []):
                    if iid not in ids:
                        ids.append(iid)
    if not ids:
        return 1, []
    return len(ids), ids


def isoforms_gene(sym, acc):
    stream_url = (f"https://rest.uniprot.org/uniprotkb/stream"
                  f"?query=accession%3A{acc}&format=fasta&includeIsoform=true")
    fa = get(stream_url)
    entries = [(a, h, s) for a, h, s in parse_fasta(fa)
               if a and (a == acc or a.startswith(acc + "-"))]
    if not entries:
        raise ValueError("stream includeIsoform response held no FASTA entries "
                         f"for {acc}")
    ann_count, ann_ids = annotated_isoforms(acc)
    returned = {a for a, _, _ in entries}

    # Fallback: the stream returned only the canonical sequence although
    # UniProt annotates more isoforms - fetch each annotated isoform
    # accession directly before concluding anything.
    if returned == {acc} and ann_ids:
        for iid in ann_ids:
            if iid == acc or iid in returned:
                continue
            try:
                one = get(f"https://rest.uniprot.org/uniprotkb/{iid}.fasta")
                for a, h, s in parse_fasta(one):
                    if a == iid:
                        entries.append((a, h, s))
                        returned.add(a)
            except Exception as e:
                print("isoform direct fetch failed", sym, iid, e, flush=True)
            time.sleep(0.2)

    for a, head, seq in entries:
        body = head + "\n" + seq + "\n"
        save(f"{ISO_PREFIX}/{sym}_{a}.fasta", body,
             "UniProt isoforms (pride pass)", stream_url,
             note="item 2: TRUE isoform sequence, one file per isoform, split "
                  "from the stream includeIsoform FASTA; replaces the patch's "
                  "canonical-only files (meningioma/v1/patch/sequences/isoforms/)")

    canonical_only = returned == {acc}
    if not canonical_only:
        status = "OK"
        note = (f"item 2: {len(returned)} distinct sequences returned and "
                f"vaulted; UniProt annotates {ann_count} isoform(s)")
    elif ann_count is not None and ann_count <= 1:
        status = "SINGLE_ISOFORM_CONFIRMED"
        note = ("item 2: stream includeIsoform returned the canonical sequence "
                "only, and the entry JSON annotates no alternative products "
                "(annotated isoform count 1) - single-isoform gene CONFIRMED, "
                "not a silent defect")
    else:
        status = "SINGLE_ISOFORM_DISCREPANCY"
        note = (f"item 2: stream includeIsoform returned the canonical sequence "
                f"only although UniProt annotates {ann_count} isoform(s) "
                f"({', '.join(ann_ids)}); direct per-isoform fetches were tried "
                f"and the gene still yields one sequence - recorded loudly, "
                f"not silently")
    record(f"UniProt isoforms (pride pass):{sym}", status, note=note,
           isoforms_annotated=ann_count, isoforms_vaulted=len(returned),
           canonical_only=canonical_only)
    return canonical_only


def isoforms_all():
    syms = genes()
    print(f"isoforms: panel {len(syms)} unique genes", flush=True)
    results = {}
    for sym in syms:
        acc = resolve_accession(sym)
        if not acc:
            fail(f"PRIDE-pass accession resolve:{sym}",
                 ValueError("no UniProt accession resolved"))
            continue
        try:
            results[sym] = isoforms_gene(sym, acc)
        except Exception as e:
            fail(f"UniProt isoforms (pride pass):{sym}", e)
        time.sleep(0.3)
    if results and all(results.values()):
        record("UniProt isoforms (pride pass):PANEL", "PANEL_WARNING",
               note="item 2: PANEL-WIDE RESULT IS AGAIN ALL-CANONICAL - every "
                    "gene returned only its canonical sequence. This is the "
                    "patch's defect pattern repeating; per-gene statuses above "
                    "distinguish confirmed single-isoform genes from "
                    "discrepancies, but the panel result must not be read as "
                    "54 confirmed single-isoform genes without checking them")
    print(f"isoforms done: {len(results)} genes processed, "
          f"{sum(1 for v in results.values() if v)} canonical-only", flush=True)


def main():
    os.makedirs(OUT, exist_ok=True)

    pride_results()      # item 1
    isoforms_all()       # item 2

    os.makedirs(os.path.join(ROOT, "manifests"), exist_ok=True)
    mpath = os.path.join(ROOT, "manifests", "pride_manifest.json")
    with open(mpath, "w") as f:
        json.dump({"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   "items": manifest}, f, indent=1)
    c = s3client()
    if c is not None:
        body = open(mpath, "rb").read()
        c.put_object(Bucket=os.environ.get("B2_BUCKET", "kilambi-research"),
                     Key=f"{PRIDE_PREFIX}/manifests/pride_manifest.json", Body=body,
                     Metadata={"sha256": hashlib.sha256(body).hexdigest()})
        print("pride manifest uploaded to B2", flush=True)
    ok = sum(1 for e in manifest if e.get("key"))
    bad = sum(1 for e in manifest if e.get("status") in ("FAILED", "SKIPPED"))
    print(f"DONE items={ok} failed_or_skipped={bad}", flush=True)


if __name__ == "__main__":
    main()
