#!/usr/bin/env python3
"""Meningioma completion pass. Runs OFF-VM (GitHub Actions) only.

Closes the five protein-data items that FAILED in the 2026-12-05 patch run
(record: patch-verify-2026-12-05.md). Same vault contract as the fetch /
top-up / patch scripts: upload-as-you-go to s3://kilambi-research, SHA-256
in object metadata, HEAD-verified per file, one manifest JSON vaulted at
the end, failures recorded in the manifest and never fatal.

Vault prefix for this pass: meningioma/v1/completion/
Manifest: meningioma/v1/completion/manifests/completion_manifest.json
Env: B2_KEY_ID, B2_APP_KEY, B2_BUCKET (default kilambi-research).

Items:
 1. BioGRID: the patch's two Latest-Release URLs returned HTML landing
    pages. This pass enumerates the release directory listings on
    downloads.thebiogrid.org (Release-Archive newest version first, then
    Latest-Release; downloads.biogrid.org mirrors as fallback), finds the
    exact BIOGRID-ALL-<version>.tab3.zip filename from the listing rather
    than guessing a version, and downloads it with a browser-like
    User-Agent. The ZIP-magic refusal check is kept: HTML is never
    vaulted. If every route fails, the manifest failure entry lists every
    route tried.
 2. CORUM: allComplexes.txt.zip retried from mips.helmholtz-muenchen.de
    with a browser-like UA (https download path, then http). PLUS the EBI
    Complex Portal complete human complex set (complextab, taxon 9606)
    pulled as a SEPARATE source named "Complex Portal" under its own
    keys: a complement to CORUM, never a silent substitute.
 3. ChEMBL for SMO (UniProt Q99835) and TRAF2 (Q12933): the patch got
    HTTP 500 from the target search. Targets are resolved by UniProt
    accession via the ChEMBL API cross-reference filter
    (target.json?target_components__accession=<acc>), with the search
    endpoint as fallback; target JSON and FULLY PAGINATED activities JSON
    are vaulted under completion keys carrying the CORRECT accession.
    get() retries 5xx with backoff. The old wrong-protein (SMOX/TANK)
    objects are not touched.
 4. GWAS Catalog: the patch's routes 404'd. This pass lists
    ftp.ebi.ac.uk/pub/databases/gwas/releases/latest/ to find the exact
    current release filename (ontology-annotated associations table
    preferred), falls back to the patch's three URLs, and finally to the
    GWAS REST API v2 (paged, capped, labelled as API-sourced). The landed
    URL is recorded in the manifest note.
 5. CCDS: CCDS_protein.current.fasta.gz and CCDS_nucleotide.current.
    fasta.gz 404'd at the old FTP path. This pass lists
    ftp.ncbi.nlm.nih.gov/pub/CCDS/, locates the current human directory
    from the listing (current_human preferred), and pulls both files
    from there; the patch's original URL is retried last.
"""
import hashlib, io, json, os, re, sys, time, urllib.parse
import urllib.request, urllib.error

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
OUT = os.path.join(os.getcwd(), "vault_completion")
PREFIX = "meningioma/v1"
COMPLETION = "meningioma/v1/completion"
UA = {"User-Agent": "meningioma-research/1.0 (kilambi research data acquisition)"}
# Browser-like UA for hosts that serve landing pages to non-browser agents
# (the patch's BioGRID/CORUM failure mode).
BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/126.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/zip,*/*",
}
manifest = []
_s3 = None

# Item 3: gene -> CORRECT UniProt accession (audit-verified; the patch's
# SMO/TRAF2 ChEMBL pulls failed with HTTP 500, BAP1 landed)
CHEMBL_FIX = {"SMO": "Q99835", "TRAF2": "Q12933"}
# Item 5
CCDS_FILES = ["CCDS_protein.current.fasta.gz", "CCDS_nucleotide.current.fasta.gz"]


def s3client():
    global _s3
    if _s3 is None and os.environ.get("B2_KEY_ID"):
        import boto3
        _s3 = boto3.client("s3", endpoint_url="https://s3.us-east-005.backblazeb2.com",
                           aws_access_key_id=os.environ["B2_KEY_ID"],
                           aws_secret_access_key=os.environ["B2_APP_KEY"])
    return _s3


def get(url, binary=False, timeout=300, data=None, headers=None):
    """Same contract as the patch script, plus backoff retries on 5xx
    (item 3: ChEMBL returned HTTP 500 at patch time)."""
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


def attempt(fn, label):
    try:
        fn()
    except Exception as e:
        fail(label, e)


HREF_RE = re.compile(r'href="([^"]+)"', re.I)


def list_dir(url, headers=None):
    """Fetch an FTP-over-HTTPS directory listing page and return the
    relative href names it carries (files and subdirectories, the latter
    keeping their trailing slash). Used to discover exact current
    filenames instead of guessing versions or paths."""
    html = get(url, headers=headers)
    names = []
    for h in HREF_RE.findall(html):
        h = urllib.parse.unquote(h).strip()
        if not h or h.startswith("?") or h.startswith("#"):
            continue
        if h.startswith("http://") or h.startswith("https://"):
            # absolute link: keep only its final path segment form
            h = h.rstrip("/").rsplit("/", 1)[-1]
        if h in ("..", "../", ".", "./") or h.startswith("/"):
            continue
        names.append(h)
    return names


def zip_guarded(key, urls, source, note, headers=None):
    """Same ZIP-magic guard as the patch script: an HTML landing page can
    never be vaulted as data. Returns the URL that landed."""
    last = None
    for url in urls:
        try:
            raw = get(url, binary=True, timeout=1800, headers=headers)
            if raw[:2] != b"PK":
                raise ValueError(f"response is not a ZIP (first bytes {raw[:40]!r}, {len(raw)} bytes) - landing page refused")
            save(key, raw, source, url, note=note)
            return url
        except Exception as e:
            last = e
            print("zip attempt failed", url, e, flush=True)
    raise last


# ---------------------------------------------------------------- item 1
def biogrid():
    """Discover the current release archive from directory listings.
    Candidate order per directory: BIOGRID-ALL-<version>.tab3.zip first,
    then BIOGRID-ORGANISM-Homo_sapiens-<version>.tab3.zip. Version
    subdirectories of Release-Archive are entered newest first."""
    roots = [
        "https://downloads.thebiogrid.org/BioGRID/Release-Archive/",
        "https://downloads.thebiogrid.org/BioGRID/Latest-Release/",
        "https://downloads.biogrid.org/BioGRID/Release-Archive/",
        "https://downloads.biogrid.org/BioGRID/Latest-Release/",
    ]
    routes_tried = []
    last = None

    def try_file(url):
        nonlocal last
        routes_tried.append(url)
        raw = get(url, binary=True, timeout=1800, headers=BROWSER_HEADERS)
        if raw[:2] != b"PK":
            raise ValueError(f"response is not a ZIP (first bytes {raw[:40]!r}, {len(raw)} bytes) - landing page refused")
        fname = url.rsplit("/", 1)[-1]
        save(f"{COMPLETION}/interactions/biogrid/{fname}", raw, "BioGRID (completion)", url,
             note="completion item 1: exact release filename taken from the directory "
                  "listing at its parent directory; ZIP-verified; replaces the patch's "
                  "HTML landing pages")

    for root in roots:
        try:
            names = list_dir(root, headers=BROWSER_HEADERS)
        except Exception as e:
            routes_tried.append(f"{root} [listing failed: {type(e).__name__}: {e}]")
            last = e
            continue
        files = [n for n in names if not n.endswith("/")]
        dirs = [n for n in names if n.endswith("/")]
        candidates = [f for f in files if re.match(r"BIOGRID-ALL-.+\.tab3\.zip$", f)]
        candidates += [f for f in files if re.match(r"BIOGRID-ORGANISM-Homo_sapiens-.+\.tab3\.zip$", f)]
        for cand in candidates:
            try:
                try_file(root + cand)
                return
            except Exception as e:
                last = e
                print("biogrid attempt failed", root + cand, e, flush=True)
        # version subdirectories, newest first (e.g. BIOGRID-4.4.247/ or 4.4.247/)
        vers = []
        for d in dirs:
            m = re.search(r"(\d+)\.(\d+)\.(\d+)", d)
            if m:
                vers.append((tuple(int(x) for x in m.groups()), d))
        for _, d in sorted(vers, reverse=True)[:3]:
            sub_url = root + d
            try:
                sub = list_dir(sub_url, headers=BROWSER_HEADERS)
            except Exception as e:
                routes_tried.append(f"{sub_url} [listing failed: {type(e).__name__}: {e}]")
                last = e
                continue
            sfiles = [n for n in sub if not n.endswith("/")]
            scands = [f for f in sfiles if re.match(r"BIOGRID-ALL-.+\.tab3\.zip$", f)]
            scands += [f for f in sfiles if re.match(r"BIOGRID-ORGANISM-Homo_sapiens-.+\.tab3\.zip$", f)]
            for cand in scands:
                try:
                    try_file(sub_url + cand)
                    return
                except Exception as e:
                    last = e
                    print("biogrid attempt failed", sub_url + cand, e, flush=True)
    fail("Completion BioGRID", last or ValueError("no BioGRID routes produced a ZIP"),
         note="completion item 1: every route failed; routes tried: " + "; ".join(routes_tried))


# ---------------------------------------------------------------- item 2
def corum():
    attempt(lambda: zip_guarded(
        f"{COMPLETION}/complexes/corum/allComplexes.txt.zip",
        ["https://mips.helmholtz-muenchen.de/corum/download/allComplexes.txt.zip",
         "http://mips.helmholtz-muenchen.de/corum/download/allComplexes.txt.zip"],
        "CORUM (completion)",
        "completion item 2: retried with browser-like UA; ZIP-verified; the patch's "
        "attempts were refused as HTML landing pages",
        headers=BROWSER_HEADERS),
        "Completion CORUM")


def complex_portal():
    """EBI Complex Portal complete human complex set (complextab). A
    complement to CORUM under its own source name and keys."""
    base = "https://ftp.ebi.ac.uk/pub/databases/intact/complex/current/complextab/"
    names = list_dir(base)
    files = [n for n in names if not n.endswith("/")]
    pick = None
    for want in ("9606.tsv",):
        if want in files:
            pick = want
            break
    if pick is None:
        for f in files:
            if "9606" in f and f.endswith(".tsv"):
                pick = f
                break
    if pick is None:
        for f in files:
            if re.search(r"homo|sapiens|human", f, re.I) and f.endswith(".tsv"):
                pick = f
                break
    if pick is None:
        raise ValueError(f"no human (taxon 9606) complextab file in listing: {files[:20]}")
    url = base + pick
    raw = get(url, binary=True, timeout=900)
    head = raw[:200].decode("utf-8", "replace")
    if raw[:2] == b"PK" or "<html" in head.lower():
        raise ValueError("response is not a plain complextab TSV")
    save(f"{COMPLETION}/complexes/complex_portal/{pick}", raw, "Complex Portal", url,
         note="completion item 2: EBI Complex Portal complete human complex set "
              "(complextab, taxon 9606); a complement to CORUM, NOT a substitute; "
              "separate source, separate keys")


# ---------------------------------------------------------------- item 3
def chembl_gene(sym, acc):
    base = "https://www.ebi.ac.uk/chembl/api/data"
    # Resolve targets by UniProt cross-reference (documented filter), with
    # the accession search endpoint as fallback (the patch's route, which
    # returned HTTP 500; get() now backs off on 5xx).
    xref_url = f"{base}/target.json?target_components__accession={acc}&format=json&limit=100"
    targets, landed_url = [], xref_url
    try:
        j = json.loads(get(xref_url))
        targets = j.get("targets", [])
    except Exception as e:
        print("chembl xref failed", sym, e, flush=True)
    if not targets:
        search_url = f"{base}/target/search.json?q={acc}"
        j = json.loads(get(search_url))
        targets = j.get("targets", [])
        landed_url = search_url
    if not targets:
        raise ValueError(f"ChEMBL resolved no targets for {sym} ({acc})")
    save(f"{COMPLETION}/ligands/chembl/{sym}_{acc}_target.json",
         json.dumps({"query_accession": acc, "source_url": landed_url,
                     "targets": targets}, indent=1),
         "ChEMBL (completion)", landed_url,
         note="completion item 3: target(s) resolved by UniProt accession "
              "cross-reference; CORRECT accession (the vault's older SMO/TRAF2 "
              "ChEMBL records describe SMOX/TANK and stay untouched)")

    def rank(t):
        return (t.get("organism") == "Homo sapiens",
                t.get("target_type") == "SINGLE PROTEIN")
    for tgt in sorted(targets, key=rank, reverse=True)[:3]:
        tid = tgt["target_chembl_id"]
        offset, page, total = 0, 0, None
        while True:
            url = f"{base}/activity.json?target_chembl_id={tid}&limit=1000&offset={offset}"
            raw = get(url, timeout=600)
            a = json.loads(raw)
            save(f"{COMPLETION}/ligands/chembl/{sym}_{acc}_{tid}_activities_p{page:03d}.json",
                 raw, "ChEMBL (completion)", url,
                 note=f"completion item 3: activities page {page} for {tid} "
                      f"(UniProt {acc}); paginated in full")
            meta = a.get("page_meta", {})
            total = meta.get("total_count", total)
            page += 1
            offset += 1000
            if not meta.get("next") or (total is not None and offset >= total):
                break
            time.sleep(0.3)
        print(f"chembl {sym} {tid}: {page} activity pages, total_count={total}", flush=True)


def chembl_fix():
    for sym, acc in CHEMBL_FIX.items():
        attempt(lambda sym=sym, acc=acc: chembl_gene(sym, acc),
                f"Completion ChEMBL:{sym}")
        time.sleep(0.3)


# ---------------------------------------------------------------- item 4
def gwas():
    routes_tried = []
    last = None
    base = "https://ftp.ebi.ac.uk/pub/databases/gwas/releases/latest/"

    def vault_gwas(url, fname):
        raw = get(url, binary=True, timeout=1800)
        if fname.endswith(".zip"):
            if raw[:2] != b"PK":
                raise ValueError("release .zip does not carry ZIP magic")
        elif fname.endswith(".gz"):
            if raw[:2] != b"\x1f\x8b":
                raise ValueError("release .gz does not carry gzip magic")
        else:
            head = raw[:200].decode("utf-8", "replace")
            if raw[:2] == b"PK" or "<html" in head.lower():
                raise ValueError("response is not a plain association table")
        save(f"{COMPLETION}/variants/gwas_catalog/{fname}", raw,
             "GWAS Catalog (completion)", url,
             note=f"completion item 4: landed via {url}")

    # Route A: enumerate the current release directory, exact filename.
    try:
        names = list_dir(base)
        files = [n for n in names if not n.endswith("/")]
        picks = [f for f in files if "associations_ontology-annotated" in f]
        picks += [f for f in files if "gwas-catalog-associations" in f and f not in picks]
        for fname in picks:
            url = base + fname
            routes_tried.append(url)
            try:
                vault_gwas(url, fname)
                return
            except Exception as e:
                last = e
                print("gwas attempt failed", url, e, flush=True)
    except Exception as e:
        routes_tried.append(f"{base} [listing failed: {type(e).__name__}: {e}]")
        last = e

    # Route B: the patch's three URLs, retried.
    for url in [
        "https://ftp.ebi.ac.uk/pub/databases/gwas/releases/latest/gwas-catalog-associations_ontology-annotated.tsv",
        "https://www.ebi.ac.uk/gwas/api/search/downloads/full",
        "https://www.ebi.ac.uk/gwas/api/search/downloads/alternative",
    ]:
        if url in routes_tried:
            continue
        routes_tried.append(url)
        try:
            vault_gwas(url, "gwas_catalog_associations_full.tsv")
            return
        except Exception as e:
            last = e
            print("gwas attempt failed", url, e, flush=True)

    # Route C: GWAS REST API v2, paged and capped; labelled as API-sourced
    # (different shape from the release table, never passed off as it).
    max_pages = int(os.environ.get("GWAS_V2_MAX_PAGES", "100"))
    try:
        landed = 0
        for page in range(max_pages):
            url = f"https://www.ebi.ac.uk/gwas/rest/api/v2/associations?size=1000&page={page}"
            if page == 0:
                routes_tried.append(url + " (paged)")
            raw = get(url, timeout=600)
            j = json.loads(raw)
            items = (j.get("_embedded") or {}).get("associations") or []
            if not items:
                break
            save(f"{COMPLETION}/variants/gwas_catalog/rest_v2_associations_p{page:03d}.json",
                 raw, "GWAS Catalog REST API v2 (completion)", url,
                 note="completion item 4: release-file routes failed; REST API v2 "
                      "paged dump, page %d; API shape, not the release table" % page)
            landed += 1
            time.sleep(0.3)
        if landed:
            print(f"gwas: REST API v2 landed {landed} pages", flush=True)
            return
        raise ValueError("REST API v2 returned no associations")
    except Exception as e:
        last = e
        print("gwas v2 attempt failed", e, flush=True)

    fail("Completion GWAS Catalog", last or ValueError("no GWAS routes landed"),
         note="completion item 4: every route failed; routes tried: " + "; ".join(routes_tried))


# ---------------------------------------------------------------- item 5
def ccds():
    root = "https://ftp.ncbi.nlm.nih.gov/pub/CCDS/"
    routes_tried = []
    found = {}  # filename -> landed url

    def try_dir(dir_url):
        names = list_dir(dir_url)
        files = [n for n in names if not n.endswith("/")]
        for fn_ in CCDS_FILES:
            if fn_ in found:
                continue
            match = fn_ if fn_ in files else next(
                (f for f in files
                 if ("protein.current.fasta" in f if "protein" in fn_
                     else "nucleotide.current.fasta" in f) and f.endswith(".gz")),
                None)
            if match:
                url = dir_url + match
                routes_tried.append(url)
                raw = get(url, binary=True, timeout=900)
                if raw[:2] != b"\x1f\x8b":
                    raise ValueError(f"{match} does not carry gzip magic (first bytes {raw[:20]!r})")
                save(f"{COMPLETION}/sequences/ccds/{match}", raw, "CCDS (completion)", url,
                     note=f"completion item 5: landed via {url}; the patch's old FTP "
                          "path 404'd; directory discovered from the /pub/CCDS/ listing")
                found[fn_] = url

    # Discover candidate directories from the /pub/CCDS/ listing:
    # current_human first, then any human directory, then the root itself.
    candidate_dirs = []
    try:
        names = list_dir(root)
        dirs = [n for n in names if n.endswith("/")]
        for pat in ("current_human", "human"):
            candidate_dirs += [root + d for d in dirs if pat in d.lower()]
        candidate_dirs += [root + d for d in dirs
                           if root + d not in candidate_dirs]
    except Exception as e:
        routes_tried.append(f"{root} [listing failed: {type(e).__name__}: {e}]")
    candidate_dirs.append(root + "current_human/")  # direct guess if listing failed
    candidate_dirs.append(root)

    seen_dirs = set()
    for dir_url in candidate_dirs:
        if len(found) == len(CCDS_FILES):
            break
        if dir_url in seen_dirs:
            continue
        seen_dirs.add(dir_url)
        try:
            try_dir(dir_url)
        except Exception as e:
            routes_tried.append(f"{dir_url} [failed: {type(e).__name__}: {e}]")
            print("ccds dir attempt failed", dir_url, e, flush=True)

    # Last resort: the patch's original URL, retried verbatim.
    for fn_ in CCDS_FILES:
        if fn_ not in found:
            url = f"{root}current_human/{fn_}"
            if url not in routes_tried:
                routes_tried.append(url)
                try:
                    raw = get(url, binary=True, timeout=900)
                    if raw[:2] != b"\x1f\x8b":
                        raise ValueError("response does not carry gzip magic")
                    save(f"{COMPLETION}/sequences/ccds/{fn_}", raw, "CCDS (completion)", url,
                         note="completion item 5: landed via the original FTP path on retry")
                    found[fn_] = url
                except Exception as e:
                    print("ccds original-path attempt failed", url, e, flush=True)

    for fn_ in CCDS_FILES:
        if fn_ not in found:
            fail(f"Completion CCDS:{fn_}", ValueError("not found on any route"),
                 note="completion item 5: routes tried: " + "; ".join(routes_tried))


def main():
    os.makedirs(OUT, exist_ok=True)

    attempt(biogrid, "Completion BioGRID")          # item 1
    corum()                                         # item 2 (CORUM)
    attempt(complex_portal, "Completion Complex Portal")  # item 2 (complement)
    chembl_fix()                                    # item 3
    attempt(gwas, "Completion GWAS Catalog")        # item 4
    attempt(ccds, "Completion CCDS")                # item 5

    os.makedirs(os.path.join(ROOT, "manifests"), exist_ok=True)
    mpath = os.path.join(ROOT, "manifests", "completion_manifest.json")
    with open(mpath, "w") as f:
        json.dump({"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   "items": manifest}, f, indent=1)
    c = s3client()
    if c is not None:
        body = open(mpath, "rb").read()
        c.put_object(Bucket=os.environ.get("B2_BUCKET", "kilambi-research"),
                     Key=f"{COMPLETION}/manifests/completion_manifest.json", Body=body,
                     Metadata={"sha256": hashlib.sha256(body).hexdigest()})
        print("completion manifest uploaded to B2", flush=True)
    ok = sum(1 for e in manifest if e.get("key"))
    bad = sum(1 for e in manifest if e.get("status") in ("FAILED", "SKIPPED"))
    print(f"DONE items={ok} failed_or_skipped={bad}", flush=True)


if __name__ == "__main__":
    main()
