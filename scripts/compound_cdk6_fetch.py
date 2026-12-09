#!/usr/bin/env python3
"""CDK6/CDK4 compound-stage acquisition. Runs OFF-VM (GitHub Actions only).

Fetches, for the meningioma programme compound stage (N5 stages 1-2):
  1. RCSB PDB: candidate X-ray entries for CDK6 (UniProt Q00534) and CDK4
     (P11802) via search.rcsb.org + data.rcsb.org, written to
     structure_candidates.tsv (same columns and drug-like ligand filter as
     the programme's earlier fetch_structures.py). A shortlist of up to 6
     entries per gene is then auto-selected and the PDB files downloaded
     from files.rcsb.org.
  2. ChEMBL: human CDK6 and CDK4 targets resolved by UniProt accession;
     all IC50/Ki/Kd activity records with standard_relation "=" or "<="
     written as one TSV per target.
  3. PubChem PUG REST: SDFs (3D preferred, 2D fallback) for the four
     control drugs abemaciclib, palbociclib, ribociclib, trilaciclib,
     with CIDs recorded.

Every landed file is SHA-256 hashed, uploaded to
s3://kilambi-research/meningioma/v1/compound-cdk6/ with the hash stored
as object metadata, and HEAD-verified. A manifest JSON
(manifests/compound_cdk6_manifest.json) records source, URL,
retrieved-at, bytes and SHA-256 per item; failures are recorded as
FAILED entries, never hidden.

Shortlist rule (recorded in the manifest): among entries with at least
one drug-like ligand, sort by resolution ascending (missing resolution
last); entries whose ligand name matches a known CDK inhibitor
chemotype (palbociclib, ribociclib, abemaciclib, trilaciclib,
dinaciclib, flavopiridol/alvocidib, roscovitine/seliciclib,
purvalanol, olomoucine, staurosporine) are preferred within the same
resolution rank by a stable pre-sort; take up to 6 per gene.

Env: B2_KEY_ID, B2_APP_KEY (required), B2_BUCKET (default
kilambi-research).
"""
import hashlib, json, os, sys, time, urllib.parse, urllib.request, urllib.error

PREFIX = "meningioma/v1/compound-cdk6"
BUCKET = os.environ.get("B2_BUCKET", "kilambi-research")
UA = {"User-Agent": "meningioma-research/1.0 (kilambi research data acquisition)"}
TARGETS = {"CDK6": "Q00534", "CDK4": "P11802"}
CONTROLS = ["abemaciclib", "palbociclib", "ribociclib", "trilaciclib"]
KNOWN_INHIBITOR_NAMES = ("palbociclib", "ribociclib", "abemaciclib",
                         "trilaciclib", "dinaciclib", "flavopiridol",
                         "alvocidib", "roscovitine", "seliciclib",
                         "purvalanol", "olomoucine", "staurosporine")
NONDRUG_PREFIXES = ("SO4:", "GOL:", "EDO:", "HOH:", "MG:", "ZN:", "CL:",
                    "NA:", "PO4:", "ACT:", "PEG:", "DMS:", "TRS:", "FMT:",
                    "CA:", "NI:", "CO:")

WORK = os.path.join(os.getcwd(), "compound_cdk6_out")
manifest = []
_s3 = None


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def s3client():
    global _s3
    if _s3 is None:
        import boto3
        _s3 = boto3.client(
            "s3", endpoint_url="https://s3.us-east-005.backblazeb2.com",
            aws_access_key_id=os.environ["B2_KEY_ID"],
            aws_secret_access_key=os.environ["B2_APP_KEY"])
    return _s3


def fetch(url, binary=False, data=None, headers=None, timeout=180):
    last = None
    for i in range(5):
        try:
            req = urllib.request.Request(url, data=data,
                                         headers={**UA, **(headers or {})})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                body = r.read()
                return body if binary else body.decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (429, 500, 502, 503, 504) and i < 4:
                time.sleep(15 * (i + 1)); continue
            raise
        except Exception as e:
            last = e
            if i < 4:
                time.sleep(10 * (i + 1)); continue
            raise
    raise last


def save(relpath, content, source, url, note=""):
    """Write locally, hash, upload to B2 with sha256 metadata, HEAD-verify."""
    if isinstance(content, str):
        content = content.encode()
    path = os.path.join(WORK, relpath)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(content)
    sha = hashlib.sha256(content).hexdigest()
    entry = {"key": f"{PREFIX}/{relpath}", "source": source, "url": url,
             "bytes": len(content), "sha256": sha, "note": note,
             "retrieved_at": now()}
    try:
        c = s3client()
        c.put_object(Bucket=BUCKET, Key=entry["key"], Body=content,
                     Metadata={"sha256": sha})
        head = c.head_object(Bucket=BUCKET, Key=entry["key"])
        entry["b2_verified"] = head["Metadata"].get("sha256") == sha
    except Exception as e:
        entry["b2_verified"] = False
        entry["b2_error"] = f"{type(e).__name__}: {e}"[:300]
    manifest.append(entry)
    print("saved", relpath, len(content), "b2_verified", entry.get("b2_verified"), flush=True)
    return entry


def attempt(fn, label):
    try:
        fn()
    except Exception as e:
        manifest.append({"key": None, "source": label, "status": "FAILED",
                         "error": f"{type(e).__name__}: {e}"[:400],
                         "retrieved_at": now()})
        print("FAILED", label, e, flush=True)


# ---------------------------------------------------------------- RCSB
def rcsb_candidates():
    def post_json(url, payload):
        return json.loads(fetch(url, data=json.dumps(payload).encode(),
                                headers={"Content-Type": "application/json"}))

    def get_json(url):
        return json.loads(fetch(url))

    rows = []
    for gene, uniprot in TARGETS.items():
        query = {
            "query": {"type": "group", "logical_operator": "and", "nodes": [
                {"type": "terminal", "service": "text",
                 "parameters": {"attribute": "rcsb_polymer_entity_container_identifiers.reference_sequence_identifiers.database_accession",
                                "operator": "exact_match", "value": uniprot}},
                {"type": "terminal", "service": "text",
                 "parameters": {"attribute": "exptl.method",
                                "operator": "exact_match", "value": "X-RAY DIFFRACTION"}}]},
            "return_type": "entry",
            "request_options": {"paginate": {"start": 0, "rows": 1000},
                                "results_content_type": ["experimental"]}}
        res = post_json("https://search.rcsb.org/rcsbsearch/v2/query", query)
        ids = [r["identifier"] for r in res.get("result_set", [])]
        print(f"{gene} ({uniprot}): {len(ids)} X-ray entries", flush=True)
        for pdb_id in ids:
            d = get_json(f"https://data.rcsb.org/rest/v1/core/entry/{pdb_id}")
            try:
                resolution = d["rcsb_entry_info"]["resolution_combined"][0]
            except Exception:
                resolution = None
            ligands = []
            np_ids = d.get("rcsb_entry_container_identifiers", {}).get("non_polymer_entity_ids", []) or []
            for np_id in np_ids:
                try:
                    nd = get_json(f"https://data.rcsb.org/rest/v1/core/nonpolymer_entity/{pdb_id}/{np_id}")
                    comp = nd["pdbx_entity_nonpoly"]["comp_id"]
                    name = nd["pdbx_entity_nonpoly"].get("name", "")
                    ligands.append(f"{comp}:{name}")
                except Exception:
                    pass
            title = d.get("struct", {}).get("title", "")
            rows.append((gene, pdb_id, resolution, ligands, title))
            time.sleep(0.1)
    lines = ["gene\tpdb_id\tresolution\tligands_all\tligands_druglike\ttitle"]
    for gene, pdb_id, resolution, ligands, title in rows:
        druglike = [l for l in ligands if not l.startswith(NONDRUG_PREFIXES)]
        lines.append("\t".join([gene, pdb_id, "" if resolution is None else str(resolution),
                                "; ".join(ligands), "; ".join(druglike), title]))
    save("structures/structure_candidates.tsv", "\n".join(lines) + "\n",
         "RCSB PDB", "search.rcsb.org + data.rcsb.org",
         note=f"{len(rows)} candidate entries for CDK6/CDK4")
    return rows


def rcsb_shortlist_and_download(rows):
    shortlist = {}
    for gene in TARGETS:
        cand = []
        for g, pdb_id, resolution, ligands, title in rows:
            if g != gene:
                continue
            druglike = [l for l in ligands if not l.startswith(NONDRUG_PREFIXES)]
            if not druglike:
                continue
            known = any(any(k in l.lower() for k in KNOWN_INHIBITOR_NAMES)
                        for l in druglike)
            cand.append((pdb_id, resolution, druglike, known))
        # stable pre-sort: known-inhibitor chemotype first, then the main
        # sort by resolution ascending (missing resolution last)
        cand.sort(key=lambda x: (not x[3],))
        cand.sort(key=lambda x: (x[1] is None, x[1] if x[1] is not None else 999.0))
        chosen = cand[:6]
        shortlist[gene] = [{"pdb_id": c[0], "resolution": c[1],
                            "ligands_druglike": c[2],
                            "known_inhibitor_chemotype": c[3]} for c in chosen]
        for c in chosen:
            pdb_id = c[0]
            attempt(lambda pdb_id=pdb_id, gene=gene: download_structure(pdb_id, gene),
                    f"PDB download {pdb_id}")
    return shortlist


def download_structure(pdb_id, gene):
    """Legacy PDB format first; newer entries are mmCIF-only (the .pdb
    URL 404s), so fall back to the .cif file and record the format in
    the note. Local gemmi conversion to PDB happens on landing."""
    try:
        save(f"structures/{pdb_id}.pdb",
             fetch(f"https://files.rcsb.org/download/{pdb_id}.pdb", binary=True),
             "RCSB PDB", f"files.rcsb.org/download/{pdb_id}.pdb",
             note=f"shortlisted structure for {gene} (PDB format)")
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
        save(f"structures/{pdb_id}.cif",
             fetch(f"https://files.rcsb.org/download/{pdb_id}.cif", binary=True),
             "RCSB PDB", f"files.rcsb.org/download/{pdb_id}.cif",
             note=f"shortlisted structure for {gene} (mmCIF only; no legacy PDB)")


# ---------------------------------------------------------------- ChEMBL
def chembl_activities():
    base = "https://www.ebi.ac.uk/chembl/api/data"
    out = {}
    for gene, uniprot in TARGETS.items():
        def one(gene=gene, uniprot=uniprot):
            q = urllib.parse.quote(uniprot)
            t = json.loads(fetch(f"{base}/target/search.json?q={q}&limit=100"))
            target_id = None
            for hit in t.get("targets", []):
                comps = hit.get("target_components", []) or []
                if any(c.get("accession") == uniprot for c in comps):
                    target_id = hit["target_chembl_id"]
                    break
            if target_id is None:
                raise RuntimeError(f"no ChEMBL target found for {uniprot}")
            rows, offset, limit = [], 0, 1000
            while True:
                url = (f"{base}/activity.json?target_chembl_id={target_id}"
                       f"&limit={limit}&offset={offset}")
                page = json.loads(fetch(url))
                for a in page.get("activities", []):
                    if a.get("standard_type") not in ("IC50", "Ki", "Kd"):
                        continue
                    if a.get("standard_relation") not in ("=", "<="):
                        continue
                    if a.get("standard_units") not in ("nM", "uM", "µM"):
                        continue
                    rows.append([a.get("molecule_chembl_id") or "",
                                 a.get("canonical_smiles") or "",
                                 a.get("standard_type") or "",
                                 a.get("standard_relation") or "",
                                 a.get("standard_value") or "",
                                 a.get("standard_units") or "",
                                 a.get("pchembl_value") or "",
                                 a.get("assay_chembl_id") or "",
                                 a.get("document_chembl_id") or ""])
                meta = page.get("page_meta", {})
                if meta.get("next"):
                    offset += limit
                    time.sleep(0.3)
                else:
                    break
            header = ("molecule_chembl_id\tcanonical_smiles\tstandard_type\t"
                      "standard_relation\tstandard_value\tstandard_units\t"
                      "pchembl_value\tassay_chembl_id\tdocument_chembl_id")
            body = header + "\n" + "\n".join("\t".join(r) for r in rows) + "\n"
            save(f"candidates/chembl_{gene}_activities.tsv", body, "ChEMBL",
                 f"{base}/activity.json?target_chembl_id={target_id}",
                 note=f"{len(rows)} IC50/Ki/Kd records for {gene} target {target_id}")
            out[gene] = {"target_chembl_id": target_id, "records": len(rows)}
        attempt(one, f"ChEMBL:{gene}")
    return out


# ---------------------------------------------------------------- PubChem
def pubchem_controls():
    base = "https://pubchem.ncbi.nlm.nih.gov/rest/pug/compound/name"
    out = {}
    for name in CONTROLS:
        def one(name=name):
            cids = json.loads(fetch(f"{base}/{urllib.parse.quote(name)}/cids/JSON"))
            cid = cids["IdentifierList"]["CID"][0]
            sdf, kind = None, None
            try:
                sdf = fetch(f"{base}/{urllib.parse.quote(name)}/SDF?record_type=3d")
                kind = "3D"
            except Exception:
                sdf = fetch(f"{base}/{urllib.parse.quote(name)}/SDF")
                kind = "2D"
            save(f"controls/{name}.sdf", sdf, "PubChem PUG REST",
                 f"{base}/{name}/SDF", note=f"control drug {name}, CID {cid}, {kind} SDF")
            out[name] = {"cid": cid, "sdf": kind}
        attempt(one, f"PubChem:{name}")
    return out


def main():
    os.makedirs(WORK, exist_ok=True)
    if not os.environ.get("B2_KEY_ID"):
        print("B2_KEY_ID missing", file=sys.stderr); sys.exit(2)
    shortlist, chembl_info = {}, {}
    def rcsb_all():
        nonlocal shortlist
        rows = rcsb_candidates()
        shortlist = rcsb_shortlist_and_download(rows)
    attempt(rcsb_all, "RCSB candidates+shortlist")
    chembl_info = chembl_activities()
    controls_info = pubchem_controls()
    doc = {"generated_at": now(), "prefix": PREFIX,
           "shortlist_rule": ("entries with >=1 drug-like ligand; known CDK "
                              "inhibitor chemotype ligand names preferred by "
                              "stable pre-sort; then resolution ascending "
                              "(missing last); up to 6 per gene"),
           "shortlist": shortlist, "chembl": chembl_info,
           "controls": controls_info, "items": manifest}
    save("manifests/compound_cdk6_manifest.json", json.dumps(doc, indent=1),
         "manifest", "generated by compound_cdk6_fetch.py",
         note="acquisition manifest for CDK6/CDK4 compound stage")
    ok = sum(1 for e in manifest if e.get("key"))
    bad = sum(1 for e in manifest if e.get("status") == "FAILED")
    print(f"DONE items={ok} failed_steps={bad}")


if __name__ == "__main__":
    main()
