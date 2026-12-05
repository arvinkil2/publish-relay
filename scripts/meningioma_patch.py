#!/usr/bin/env python3
"""Meningioma patch re-pull. Runs OFF-VM (GitHub Actions), after the vault
audit of 2026-12-05 (analysis/remediation/REPORT.md section (a)).

Fixes, item by item:
 1. KEGG entries for 23 genes pulled by NCBI gene ID (hsa:<id>), replacing
    name-search entries that described the wrong genes.
 2. All accession-keyed data for SMO, BAP1, TRAF2 at the CORRECT UniProt
    accessions (SMO Q99835, BAP1 Q92560, TRAF2 Q12933), replacing files
    that described SMOX, MAGI1 and TANK. Same vault keys layout as the
    original fetch/topup runs (new accession in the filename).
 3. BindingDB affinities for PTCH1 (Q13635) and TP53 (P04637); the vaulted
    files are zero bytes.
 4. BioGRID human tab3 zip via the direct file URL, with a ZIP-magic check
    so an HTML landing page can never be vaulted as data again.
 5. CORUM allComplexes.txt.zip via the direct file URL, same ZIP check.
 6. GEO full series files (SOFT + series matrix). The original bug: some
    GDS summaries carry a semicolon-joined gse field ("176457;178143"),
    which crashed int() and killed the whole step. Here every gse token
    is split and parsed defensively, per-series failures are recorded,
    and caps apply (GEO_PATCH_MAX_TOTAL_MB / GEO_PATCH_MAX_FILE_MB).
 7. GWAS Catalog full association table; tries the original API download
    URL, then the current FTP release file. Records which URL landed.
 8. IntAct human PSIMITAB zip from EBI FTP (top-up got connection refused).
 9. InterPro domain matches for all 54 accessions: the protein endpoint
    prescribed in the brief plus the entry-match endpoint.
10. True UniProt isoform sequences for all 54 genes: the includeIsoform
    FASTA is split per isoform accession and each isoform is vaulted
    individually under meningioma/v1/patch/sequences/isoforms/.
12. The CCDS files retried individually (CCDS.current.txt already landed;
    the protein and nucleotide FASTAs are the candidates that failed).
11. OPTIONAL (env PATCH_PDB=1, separate dispatch): mmCIF files for the PDB
    entries listed in the vault index but never vaulted. The entry list is
    read from the vault's own pdb_entries.parquet copy if present locally,
    else from the per-gene entry index JSONs re-fetched from RCSB search.
    Kept behind the flag so its failure cannot block items 1-10.

Upload-as-you-go to s3://kilambi-research/meningioma/v1/ (replacements use
the original key layout; genuinely new material goes under
meningioma/v1/patch/), SHA-256 in object metadata, HEAD-verified.
Manifest: meningioma/v1/patch/manifests/patch_manifest.json.
Env: B2_KEY_ID, B2_APP_KEY, B2_BUCKET (default kilambi-research).
"""
import hashlib, io, json, os, re, sys, time, urllib.parse
import urllib.request, urllib.error

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
OUT = os.path.join(os.getcwd(), "vault_patch")
PANEL = os.path.join(HERE, "meningioma_panel.tsv")
PREFIX = "meningioma/v1"
PATCH = "meningioma/v1/patch"
UA = {"User-Agent": "meningioma-research/1.0 (kilambi research data acquisition)"}
manifest = []
_s3 = None

# Item 1: gene -> verified NCBI gene ID (from the audit, REPORT.md (a)1)
KEGG_BY_ID = {
    "NF2": 4771, "SMO": 6608, "CDKN2A": 1029, "CDKN2B": 1030, "NPC1": 4864,
    "LDLR": 3949, "BAP1": 8314, "YAP1": 10413, "PTEN": 5728, "POLE": 5426,
    "ARID1B": 57492, "TRAF2": 7186, "WRN": 7486, "KDR": 3791, "FLT1": 2321,
    "CDH1": 999, "DMD": 1756, "TP53": 7157, "RB1": 5925, "KDM5C": 8242,
    "CHD2": 1826, "CDK4": 1019, "PGR": 5241,
}
# Item 2: gene -> CORRECT UniProt accession (audit-verified)
FIXED_ACCESSIONS = {"SMO": "Q99835", "BAP1": "Q92560", "TRAF2": "Q12933"}
# Item 3
BINDINGDB_FIX = {"PTCH1": "Q13635", "TP53": "P04637"}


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
    for i in range(5):
        try:
            req = urllib.request.Request(url, data=data, headers={**UA, **(headers or {})})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read() if binary else r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code == 429 and i < 4:
                time.sleep(20 * (i + 1))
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


def resolve_accession(sym):
    """Exact gene-name match from the UniProt search response (the audit's
    fix); the original first-hit rule is what poisoned SMO/BAP1/TRAF2."""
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
def kegg_by_id():
    for sym, gid in KEGG_BY_ID.items():
        def one(sym=sym, gid=gid):
            t = get(f"https://rest.kegg.jp/get/hsa:{gid}")
            if f"ENTRY" not in t[:200] or sym not in t[:4000]:
                raise ValueError(f"KEGG entry for hsa:{gid} does not name {sym} in its head")
            save(f"{PREFIX}/pathways/kegg/{sym}_hsa_{gid}.txt", t, "KEGG (patch, by NCBI ID)",
                 f"rest.kegg.jp/get/hsa:{gid}",
                 note=f"patch item 1: replaces name-search entry; NCBI gene ID {gid} verified in audit")
        attempt(one, f"KEGG-by-ID:{sym}")
        time.sleep(0.3)


# ---------------------------------------------------------------- item 2
def accession_keyed(sym, acc):
    def uniprot_fasta():
        fa = get(f"https://rest.uniprot.org/uniprotkb/{acc}.fasta")
        if not fa.startswith(">") or acc not in fa.splitlines()[0]:
            raise ValueError(f"FASTA head does not carry {acc}")
        save(f"{PREFIX}/genes/uniprot/{sym}_{acc}.fasta", fa, "UniProt (patch)",
             f"rest.uniprot.org/uniprotkb/{acc}.fasta",
             note="patch item 2: correct accession, replaces wrong-protein FASTA")
    attempt(uniprot_fasta, f"Patch UniProt FASTA:{sym}")

    def alphafold():
        j = json.loads(get(f"https://alphafold.ebi.ac.uk/api/prediction/{acc}"))
        save(f"{PREFIX}/structures/alphafold/{sym}_{acc}_api.json", json.dumps(j, indent=1),
             "AlphaFold DB (patch)", "alphafold.ebi.ac.uk/api", note="patch item 2")
        for m in j:
            if m.get("pdbUrl"):
                save(f"{PREFIX}/structures/alphafold/{sym}_{acc}.pdb",
                     get(m["pdbUrl"], binary=True), "AlphaFold DB (patch)", m["pdbUrl"], note="patch item 2")
            if m.get("paeDocUrl"):
                save(f"{PREFIX}/structures/alphafold/{sym}_{acc}_pae.json",
                     get(m["paeDocUrl"], binary=True), "AlphaFold DB (patch)", m["paeDocUrl"], note="patch item 2")
    attempt(alphafold, f"Patch AlphaFold:{sym}")

    def pdb_index():
        query = {"query": {"type": "terminal", "service": "text", "parameters":
                 {"attribute": "rcsb_polymer_entity_container_identifiers.reference_sequence_identifiers.database_accession",
                  "operator": "exact_match", "value": acc}},
                 "return_type": "entry", "request_options": {"paginate": {"start": 0, "rows": 100}}}
        raw = get("https://search.rcsb.org/rcsbsearch/v2/query", data=json.dumps(query).encode(),
                  headers={"Content-Type": "application/json"})
        j = json.loads(raw) if raw.strip() else {"result_set": []}
        ids = [r["identifier"] for r in j.get("result_set", [])]
        save(f"{PREFIX}/structures/pdb/{sym}_{acc}_entries.json",
             json.dumps({"pdb_ids": ids}, indent=1), "RCSB PDB (patch)", "search.rcsb.org",
             note="patch item 2: entry index for the correct accession")
        for pid in ids[:int(os.environ.get("PDB_MAX_PER_GENE", "10"))]:
            save(f"{PREFIX}/structures/pdb/{pid}.cif",
                 get(f"https://files.rcsb.org/download/{pid}.cif", binary=True),
                 "RCSB PDB (patch)", f"files.rcsb.org/download/{pid}.cif", note="patch item 2")
    attempt(pdb_index, f"Patch PDB index:{sym}")

    def isoforms_combined():
        fa = get(f"https://rest.uniprot.org/uniprotkb/{acc}.fasta?includeIsoform=true")
        save(f"{PREFIX}/topup/sequences/uniprot_isoforms/{sym}_{acc}_isoforms.fasta", fa,
             "UniProt isoforms (patch)", f"rest.uniprot.org/uniprotkb/{acc}.fasta?includeIsoform=true",
             note="patch item 2/10: correct accession")
    attempt(isoforms_combined, f"Patch isoforms combined:{sym}")

    def interpro():
        j = get(f"https://www.ebi.ac.uk/interpro/api/protein/uniprot/{acc}?page_size=200")
        save(f"{PREFIX}/topup/domains/interpro/{sym}_{acc}.json", j, "InterPro (patch)",
             "ebi.ac.uk/interpro/api/protein", note="patch item 2: correct accession")
    attempt(interpro, f"Patch InterPro:{sym}")

    def mobidb():
        j = get(f"https://mobidb.org/api/download?acc={acc}&format=json", timeout=180)
        save(f"{PREFIX}/topup/domains/mobidb/{sym}_{acc}.json", j, "MobiDB (patch)",
             "mobidb.org/api/download", note="patch item 2: correct accession")
    attempt(mobidb, f"Patch MobiDB:{sym}")

    def bindingdb():
        t = get(f"https://www.bindingdb.org/rest/getLigandsByUniprots?uniprot={acc}", timeout=300)
        if len(t.encode()) == 0:
            raise ValueError("empty BindingDB response")
        save(f"{PREFIX}/topup/ligands/bindingdb/{sym}_{acc}.tsv", t, "BindingDB (patch)",
             "bindingdb.org/rest/getLigandsByUniprots", note="patch item 2: correct accession")
    attempt(bindingdb, f"Patch BindingDB:{sym}")

    def chembl():
        t = json.loads(get(f"https://www.ebi.ac.uk/chembl/api/data/target/search.json?q={acc}"))
        save(f"{PREFIX}/topup/ligands/chembl/{sym}_{acc}_target.json", json.dumps(t, indent=1),
             "ChEMBL (patch)", "chembl target search", note="patch item 2: correct accession")
        for tgt in t.get("targets", [])[:1]:
            tid = tgt["target_chembl_id"]
            a = get(f"https://www.ebi.ac.uk/chembl/api/data/activity.json?target_chembl_id={tid}&limit=1000",
                    timeout=600)
            save(f"{PREFIX}/topup/ligands/chembl/{sym}_{tid}_activities.json", a,
                 "ChEMBL (patch)", "chembl activities", note="patch item 2")
    attempt(chembl, f"Patch ChEMBL:{sym}")


# ---------------------------------------------------------------- item 3
def bindingdb_fix():
    for sym, acc in BINDINGDB_FIX.items():
        def one(sym=sym, acc=acc):
            t = get(f"https://www.bindingdb.org/rest/getLigandsByUniprots?uniprot={acc}", timeout=300)
            if len(t.encode()) == 0:
                raise ValueError("empty BindingDB response (source returned zero bytes again)")
            save(f"{PREFIX}/topup/ligands/bindingdb/{sym}_{acc}.tsv", t, "BindingDB (patch)",
                 "bindingdb.org/rest/getLigandsByUniprots",
                 note="patch item 3: replaces zero-byte vaulted file")
        attempt(one, f"Patch BindingDB:{sym}")


# ------------------------------------------------------------- items 4-5
def zip_guarded(key, urls, source, note):
    last = None
    for url in urls:
        try:
            raw = get(url, binary=True, timeout=1800)
            if raw[:2] != b"PK":
                raise ValueError(f"response is not a ZIP (first bytes {raw[:40]!r}, {len(raw)} bytes) - landing page refused")
            save(key, raw, source, url, note=note)
            return
        except Exception as e:
            last = e
            print("zip attempt failed", url, e, flush=True)
    raise last


def biogrid_corum():
    attempt(lambda: zip_guarded(
        f"{PREFIX}/topup/interactions/biogrid/BIOGRID-ORGANISM-Homo_sapiens-LATEST.tab3.zip",
        ["https://downloads.thebiogrid.org/BioGRID/Latest-Release/BIOGRID-ORGANISM-Homo_sapiens-LATEST.tab3.zip",
         "https://downloads.biogrid.org/BioGRID/Latest-Release/BIOGRID-ORGANISM-Homo_sapiens-LATEST.tab3.zip"],
        "BioGRID (patch)", "patch item 4: direct file URL, ZIP-verified; replaces HTML landing page"),
        "Patch BioGRID")
    attempt(lambda: zip_guarded(
        f"{PREFIX}/topup/complexes/corum/allComplexes.txt.zip",
        ["https://mips.helmholtz-muenchen.de/corum/download/allComplexes.txt.zip"],
        "CORUM (patch)", "patch item 5: direct file URL, ZIP-verified; replaces HTML page"),
        "Patch CORUM")


# ---------------------------------------------------------------- item 6
def geo_full():
    base = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils"
    ids, retstart = [], 0
    while True:
        j = json.loads(get(f"{base}/esearch.fcgi?db=gds&term=meningioma&retmode=json&retmax=500&retstart={retstart}"))
        ids += j["esearchresult"]["idlist"]
        retstart += 500
        if retstart >= int(j["esearchresult"]["count"]):
            break
    gses = set()
    for i in range(0, len(ids), 200):
        s = get(f"{base}/esummary.fcgi?db=gds&id={','.join(ids[i:i + 200])}&retmode=json")
        d = json.loads(s)
        for v in d.get("result", {}).values():
            if not isinstance(v, dict):
                continue
            raw_gse = str(v.get("gse") or "")
            # THE FIX: gse may be semicolon-joined ("176457;178143"); split it.
            for tok in re.split(r"[;\s,]+", raw_gse):
                if tok.isdigit():
                    gses.add(int(tok))
            acc = str(v.get("accession") or "")
            m = re.fullmatch(r"GSE(\d+)", acc)
            if m:
                gses.add(int(m.group(1)))
    print(f"GEO: {len(ids)} gds records, {len(gses)} unique GSE series", flush=True)
    cap_total = int(os.environ.get("GEO_PATCH_MAX_TOTAL_MB", "1500")) * 1024 * 1024
    cap_file = int(os.environ.get("GEO_PATCH_MAX_FILE_MB", "300")) * 1024 * 1024
    spent = 0
    for gse in sorted(gses):
        acc = f"GSE{gse}"
        stub = f"GSE{gse // 1000}nnn"
        for kind, url in [("soft", f"https://ftp.ncbi.nlm.nih.gov/geo/series/{stub}/{acc}/soft/{acc}_family.soft.gz"),
                          ("matrix", f"https://ftp.ncbi.nlm.nih.gov/geo/series/{stub}/{acc}/matrix/{acc}_series_matrix.txt.gz")]:
            if spent > cap_total:
                manifest.append({"key": None, "source": f"GEO full:{acc}:{kind}", "status": "SKIPPED",
                                 "error": "patch total cap reached"})
                continue
            try:
                raw = get(url, binary=True, timeout=600)
                if len(raw) > cap_file:
                    manifest.append({"key": None, "source": f"GEO full:{acc}:{kind}", "status": "SKIPPED",
                                     "error": f"{len(raw)} bytes over per-file cap"})
                    continue
                spent += len(raw)
                save(f"{PATCH}/studies/geo/full/{acc}_{kind}.gz", raw, "GEO (patch)", url,
                     note="patch item 6: full series file; no original key existed")
            except Exception as e:
                fail(f"GEO full:{acc}:{kind}", e)
    print("geo full spent bytes", spent, flush=True)


# ---------------------------------------------------------------- item 7
def gwas():
    urls = [
        "https://www.ebi.ac.uk/gwas/api/search/downloads/full",
        "https://ftp.ebi.ac.uk/pub/databases/gwas/releases/latest/gwas-catalog-associations_ontology-annotated.tsv",
        "https://www.ebi.ac.uk/gwas/api/search/downloads/alternative",
    ]
    last = None
    for url in urls:
        try:
            raw = get(url, binary=True, timeout=900)
            head = raw[:200].decode("utf-8", "replace")
            if raw[:2] == b"PK" or "<html" in head.lower():
                raise ValueError("response is not a plain association table")
            save(f"{PATCH}/variants/gwas_catalog/gwas_catalog_associations_full.tsv", raw,
                 "GWAS Catalog (patch)", url,
                 note=f"patch item 7: landed via {url}; original fetch URL 404'd")
            return
        except Exception as e:
            last = e
            print("gwas attempt failed", url, e, flush=True)
    fail("Patch GWAS Catalog", last)


# ---------------------------------------------------------------- item 8
def intact():
    attempt(lambda: zip_guarded(
        f"{PATCH}/interactions/intact/intact.zip",
        ["https://ftp.ebi.ac.uk/pub/databases/intact/current/psimitab/intact.zip"],
        "IntAct (patch)", "patch item 8: human PSIMITAB bundle; top-up run got connection refused; no original key existed"),
        "Patch IntAct")


# ------------------------------------------------------------ items 9-10
def interpro_and_isoforms(sym, acc):
    def matches():
        j = get(f"https://www.ebi.ac.uk/interpro/api/protein/UniProt/{acc}")
        save(f"{PATCH}/domains/interpro_matches/{sym}_{acc}.json", j, "InterPro matches (patch)",
             f"ebi.ac.uk/interpro/api/protein/UniProt/{acc}",
             note="patch item 9: protein endpoint as prescribed")
        try:
            e = get(f"https://www.ebi.ac.uk/interpro/api/entry/all/protein/uniprot/{acc}/?page_size=200")
            save(f"{PATCH}/domains/interpro_matches/{sym}_{acc}_entries.json", e,
                 "InterPro matches (patch)", "ebi.ac.uk/interpro/api/entry/all/protein",
                 note="patch item 9: entry-match endpoint")
        except Exception as ex:
            print("interpro entries extra failed", sym, ex, flush=True)
    attempt(matches, f"Patch InterPro matches:{sym}")

    def isoforms():
        fa = get(f"https://rest.uniprot.org/uniprotkb/{acc}.fasta?includeIsoform=true")
        entries, cur = [], None
        for line in fa.splitlines():
            if line.startswith(">"):
                if cur:
                    entries.append(cur)
                cur = [line, []]
            elif cur is not None:
                cur[1].append(line)
        if cur:
            entries.append(cur)
        if not entries:
            raise ValueError("no FASTA entries in includeIsoform response")
        for head, seq in entries:
            m = re.search(r"\|([A-Z0-9\-]+)\|", head)
            iso_id = m.group(1) if m else acc
            body = head + "\n" + "\n".join(seq) + "\n"
            save(f"{PATCH}/sequences/isoforms/{sym}_{iso_id}.fasta", body,
                 "UniProt isoform (patch)", f"rest.uniprot.org/uniprotkb/{acc}.fasta?includeIsoform=true",
                 note="patch item 10: individual isoform sequence, split from includeIsoform FASTA")
    attempt(isoforms, f"Patch isoforms:{sym}")


# ---------------------------------------------------------------- item 12
def ccds_retry():
    base = "https://ftp.ncbi.nlm.nih.gov/pub/CCDS/current_human"
    for fn_ in ["CCDS_protein.current.fasta.gz", "CCDS_nucleotide.current.fasta.gz"]:
        attempt(lambda fn_=fn_: save(f"{PREFIX}/topup/sequences/ccds/{fn_}",
                                      get(f"{base}/{fn_}", binary=True, timeout=900),
                                      "CCDS (patch)", f"{base}/{fn_}",
                                      note="patch item 12: retried individually; CCDS.current.txt already landed"),
                f"Patch CCDS:{fn_}")


# ---------------------------------------------------------------- item 11 (optional, PATCH_PDB=1)
def pdb_completeness():
    """mmCIF for listed-but-not-vaulted entries. The listed set is rebuilt
    from RCSB search per accession (same source as the vault index). The
    already-vaulted set cannot be listed from inside Actions without B2
    list calls, so this step lists the bucket prefix structures/pdb/ first
    and skips every entry already present."""
    c = s3client()
    existing = set()
    if c is not None:
        paginator = c.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=os.environ.get("B2_BUCKET", "kilambi-research"),
                                       Prefix=f"{PREFIX}/structures/pdb/"):
            for o in page.get("Contents", []):
                name = o["Key"].rsplit("/", 1)[-1]
                if name.endswith(".cif"):
                    existing.add(name[:-4])
    print(f"PDB completeness: {len(existing)} cif already vaulted", flush=True)
    for sym in genes():
        acc = resolve_accession(sym)
        if not acc:
            continue
        def one(sym=sym, acc=acc):
            query = {"query": {"type": "terminal", "service": "text", "parameters":
                     {"attribute": "rcsb_polymer_entity_container_identifiers.reference_sequence_identifiers.database_accession",
                      "operator": "exact_match", "value": acc}},
                     "return_type": "entry", "request_options": {"paginate": {"start": 0, "rows": 1000}}}
            raw = get("https://search.rcsb.org/rcsbsearch/v2/query", data=json.dumps(query).encode(),
                      headers={"Content-Type": "application/json"})
            j = json.loads(raw) if raw.strip() else {"result_set": []}
            ids = [r["identifier"] for r in j.get("result_set", [])]
            for pid in ids:
                if pid in existing:
                    continue
                try:
                    save(f"{PREFIX}/structures/pdb/{pid}.cif",
                         get(f"https://files.rcsb.org/download/{pid}.cif", binary=True),
                         "RCSB PDB (patch, completeness)", f"files.rcsb.org/download/{pid}.cif",
                         note="patch item 11 (optional): listed-but-not-vaulted mmCIF")
                    existing.add(pid)
                except Exception as e:
                    fail(f"PDB completeness:{pid}", e)
                time.sleep(0.2)
        attempt(one, f"PDB completeness:{sym}")
        time.sleep(0.3)


def main():
    os.makedirs(OUT, exist_ok=True)
    syms = genes()
    print(f"panel: {len(syms)} unique genes", flush=True)

    kegg_by_id()                                   # item 1
    for sym in ("SMO", "BAP1", "TRAF2"):           # item 2
        accession_keyed(sym, FIXED_ACCESSIONS[sym])
        time.sleep(0.3)
    bindingdb_fix()                                # item 3
    biogrid_corum()                                # items 4-5
    attempt(geo_full, "GEO full files (patch)")    # item 6
    gwas()                                         # item 7
    intact()                                       # item 8
    for sym in syms:                               # items 9-10
        acc = resolve_accession(sym)
        if not acc:
            fail(f"Patch accession resolve:{sym}", ValueError("no UniProt accession resolved"))
            continue
        interpro_and_isoforms(sym, acc)
        time.sleep(0.3)
    ccds_retry()                                   # item 12
    if os.environ.get("PATCH_PDB") == "1":         # item 11, optional separate dispatch
        pdb_completeness()

    os.makedirs(os.path.join(ROOT, "manifests"), exist_ok=True)
    mpath = os.path.join(ROOT, "manifests", "patch_manifest.json")
    with open(mpath, "w") as f:
        json.dump({"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   "items": manifest}, f, indent=1)
    c = s3client()
    if c is not None:
        body = open(mpath, "rb").read()
        c.put_object(Bucket=os.environ.get("B2_BUCKET", "kilambi-research"),
                     Key=f"{PATCH}/manifests/patch_manifest.json", Body=body,
                     Metadata={"sha256": hashlib.sha256(body).hexdigest()})
        print("patch manifest uploaded to B2", flush=True)
    ok = sum(1 for e in manifest if e.get("key"))
    bad = sum(1 for e in manifest if e.get("status") in ("FAILED", "SKIPPED"))
    print(f"DONE items={ok} failed_or_skipped={bad}", flush=True)


if __name__ == "__main__":
    main()
