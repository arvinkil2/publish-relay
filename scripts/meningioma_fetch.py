#!/usr/bin/env python3
"""Meningioma public-data acquisition. Runs OFF-VM (GitHub Actions).

Fetches per-gene reference data (UniProt, Ensembl, NCBI Gene/ClinVar,
AlphaFold, RCSB PDB, STRING, Reactome, KEGG, Human Protein Atlas),
meningioma cohort data (cBioPortal studies + datahub tarballs), GEO
meningioma series catalogue (+ SOFT files under a size cap), and GWAS
Catalog associations. Every file is SHA-256 hashed and, when B2
credentials are present, uploaded to s3://kilambi-research/meningioma/v1/
with the hash stored as object metadata and HEAD-verified.

Env: B2_KEY_ID, B2_APP_KEY (optional locally), B2_BUCKET (default
kilambi-research), GEO_FULL_MAX (bytes cap per GEO series, default 200MB),
PDB_MAX_PER_GENE (default 10).
"""
import hashlib, io, json, os, sys, tarfile, time, urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
OUT = os.path.join(os.getcwd(), "vault_meningioma")
PANEL = os.path.join(HERE, "meningioma_panel.tsv")
PREFIX = "meningioma/v1"
UA = {"User-Agent": "meningioma-research/1.0 (kilambi research data acquisition)"}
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

def genes():
    rows = []
    with open(PANEL) as f:
        next(f)
        for line in f:
            if line.strip():
                rows.append(line.split("\t")[0].strip())
    return rows

def get(url, binary=False, timeout=120, data=None, headers=None):
    for i in range(5):
        try:
            req = urllib.request.Request(url, data=data, headers={**UA, **(headers or {})})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read() if binary else r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code == 429 and i < 4:
                time.sleep(20 * (i + 1)); continue
            raise

def save(relpath, content, source, url, note=""):
    if isinstance(content, str):
        content = content.encode()
    path = os.path.join(OUT, relpath)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(content)
    sha = hashlib.sha256(content).hexdigest()
    entry = {"key": f"{PREFIX}/{relpath}", "source": source, "url": url,
             "bytes": len(content), "sha256": sha, "note": note,
             "retrieved_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    c = s3client()
    if c is not None:
        try:
            c.put_object(Bucket=os.environ.get("B2_BUCKET", "kilambi-research"),
                         Key=entry["key"], Body=content, Metadata={"sha256": sha})
            head = c.head_object(Bucket=os.environ.get("B2_BUCKET", "kilambi-research"), Key=entry["key"])
            entry["b2_verified"] = head["Metadata"].get("sha256") == sha
            print("b2 ok", entry["key"], entry["b2_verified"], flush=True)
        except Exception as e:
            entry["b2_verified"] = False
            entry["b2_error"] = f"{type(e).__name__}: {e}"[:300]
            print("b2 FAILED", entry["key"], e, flush=True)
    manifest.append(entry)
    print("saved", relpath, len(content), flush=True)
    return entry

def attempt(fn, label):
    try:
        fn()
    except Exception as e:  # keep going; record the failure in the manifest
        manifest.append({"key": None, "source": label, "status": "FAILED",
                         "error": f"{type(e).__name__}: {e}"[:400],
                         "retrieved_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})
        print("FAILED", label, e, flush=True)

def per_gene(sym):
    acc, ensg = None, None
    def uniprot():
        nonlocal acc
        q = urllib.parse.quote(f"gene_exact:{sym} AND organism_id:9606 AND reviewed:true")
        j = json.loads(get(f"https://rest.uniprot.org/uniprotkb/search?query={q}&format=json&size=5"))
        save(f"genes/uniprot/{sym}.json", json.dumps(j, indent=1), "UniProt", "rest.uniprot.org/uniprotkb/search")
        if j.get("results"):
            acc = j["results"][0]["primaryAccession"]
            fa = get(f"https://rest.uniprot.org/uniprotkb/{acc}.fasta")
            save(f"genes/uniprot/{sym}_{acc}.fasta", fa, "UniProt", f"rest.uniprot.org/uniprotkb/{acc}.fasta")
    attempt(uniprot, f"UniProt:{sym}")
    def ensembl():
        nonlocal ensg
        j = json.loads(get(f"https://rest.ensembl.org/lookup/symbol/homo_sapiens/{sym}?content-type=application/json;expand=1"))
        save(f"genes/ensembl/{sym}.json", json.dumps(j, indent=1), "Ensembl", "rest.ensembl.org/lookup/symbol")
        ensg = j.get("id")
    attempt(ensembl, f"Ensembl:{sym}")
    def ncbi():
        base = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils"
        j = json.loads(get(f"{base}/esearch.fcgi?db=gene&term={sym}[gene]+AND+9606[taxid]&retmode=json"))
        ids = j["esearchresult"]["idlist"][:1]
        if ids:
            s = get(f"{base}/esummary.fcgi?db=gene&id={ids[0]}&retmode=json")
            save(f"genes/ncbi_gene/{sym}.json", s, "NCBI Gene", "eutils esummary gene")
        c = json.loads(get(f"{base}/esearch.fcgi?db=clinvar&term={sym}[gene]&retmode=json&retmax=1"))
        cnt = int(c["esearchresult"]["count"])
        save(f"variants/clinvar/{sym}_count.json", json.dumps({"gene": sym, "clinvar_records": cnt}),
             "ClinVar", "eutils esearch clinvar", note="record count; full variant tables via ClinVar FTP in bulk step")
    attempt(ncbi, f"NCBI:{sym}")
    if acc:
        def alphafold():
            j = json.loads(get(f"https://alphafold.ebi.ac.uk/api/prediction/{acc}"))
            save(f"structures/alphafold/{sym}_{acc}_api.json", json.dumps(j, indent=1), "AlphaFold DB", "alphafold.ebi.ac.uk/api")
            for m in j:
                if m.get("pdbUrl"):
                    save(f"structures/alphafold/{sym}_{acc}.pdb", get(m["pdbUrl"], binary=True), "AlphaFold DB", m["pdbUrl"])
                if m.get("paeDocUrl"):
                    save(f"structures/alphafold/{sym}_{acc}_pae.json", get(m["paeDocUrl"], binary=True), "AlphaFold DB", m["paeDocUrl"])
        attempt(alphafold, f"AlphaFold:{sym}")
        def pdb():
            query = {"query": {"type": "terminal", "service": "text", "parameters":
                     {"attribute": "rcsb_polymer_entity_container_identifiers.reference_sequence_identifiers.database_accession",
                      "operator": "exact_match", "value": acc}},
                     "return_type": "entry", "request_options": {"paginate": {"start": 0, "rows": 100}}}
            raw = get("https://search.rcsb.org/rcsbsearch/v2/query", data=json.dumps(query).encode(),
                      headers={"Content-Type": "application/json"})
            j = json.loads(raw) if raw.strip() else {"result_set": []}
            ids = [r["identifier"] for r in j.get("result_set", [])]
            save(f"structures/pdb/{sym}_{acc}_entries.json", json.dumps({"pdb_ids": ids}, indent=1), "RCSB PDB", "search.rcsb.org")
            for pid in ids[:int(os.environ.get("PDB_MAX_PER_GENE", "10"))]:
                save(f"structures/pdb/{pid}.cif", get(f"https://files.rcsb.org/download/{pid}.cif", binary=True),
                     "RCSB PDB", f"files.rcsb.org/download/{pid}.cif")
        attempt(pdb, f"PDB:{sym}")
        # Reactome per-gene ContentService form returned 404 in run 1;
        # pathway membership comes from the bulk UniProt2Reactome file in cohorts().
        pass
    if ensg:
        def hpa():
            j = get(f"https://www.proteinatlas.org/{ensg}.json", binary=True)
            save(f"expression/hpa/{sym}_{ensg}.json", j, "Human Protein Atlas", f"proteinatlas.org/{ensg}.json")
        attempt(hpa, f"HPA:{sym}")
    def kegg():
        t = get(f"https://rest.kegg.jp/find/hsa/{sym}")
        save(f"pathways/kegg/{sym}_find.txt", t, "KEGG", "rest.kegg.jp/find")
        for line in t.strip().splitlines():
            kid = line.split("\t")[0]
            save(f"pathways/kegg/{sym}_{kid.replace(':', '_')}.txt", get(f"https://rest.kegg.jp/get/{kid}"), "KEGG", f"rest.kegg.jp/get/{kid}")
            break
    attempt(kegg, f"KEGG:{sym}")

def networks(symbols):
    ids = "%0d".join(symbols)
    def string_net():
        t = get(f"https://string-db.org/api/tsv/network?identifiers={ids}&species=9606&required_score=400")
        save("interactions/string/panel_network.tsv", t, "STRING", "string-db.org/api network")
        enr = get(f"https://string-db.org/api/tsv/enrichment?identifiers={ids}&species=9606")
        save("interactions/string/panel_enrichment.tsv", enr, "STRING", "string-db.org/api enrichment")
    attempt(string_net, "STRING panel")

def cohorts():
    def cbio():
        j = json.loads(get("https://www.cbioportal.org/api/studies?projection=DETAILED&pageSize=100000"))
        mng = [s for s in j if "meningioma" in (s.get("name", "") + s.get("description", "")).lower()
               or s["studyId"].startswith("mng") or s.get("cancerTypeId") == "mng"]
        save("studies/cbioportal/meningioma_studies.json", json.dumps(mng, indent=1), "cBioPortal", "cbioportal.org/api/studies")
        for s in mng:
            sid = s["studyId"]
            for kind, ep in [("clinical_patients", f"studies/{sid}/clinical-data?clinicalDataType=PATIENT&pageSize=100000"),
                             ("clinical_samples", f"studies/{sid}/clinical-data?clinicalDataType=SAMPLE&pageSize=100000")]:
                attempt(lambda ep=ep, sid=sid, kind=kind: save(
                    f"studies/cbioportal/{sid}_{kind}.json",
                    get(f"https://www.cbioportal.org/api/{ep}"), "cBioPortal", ep), f"cBioPortal:{sid}:{kind}")
            def tarball(sid=sid):
                raw = get(f"https://datahub.assets.cbioportal.org/{sid}.tar.gz", binary=True, timeout=900)
                save(f"studies/cbioportal/{sid}.tar.gz", raw, "cBioPortal Datahub", f"datahub {sid}.tar.gz",
                     note="full study archive as published")
            attempt(tarball, f"cBioPortal tarball:{sid}")
    attempt(cbio, "cBioPortal")
    geo_ids_holder = []
    def geo():
        base = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils"
        ids, retstart = [], 0
        while True:
            j = json.loads(get(f"{base}/esearch.fcgi?db=gds&term=meningioma&retmode=json&retmax=500&retstart={retstart}"))
            ids += j["esearchresult"]["idlist"]
            retstart += 500
            if retstart >= int(j["esearchresult"]["count"]):
                break
        geo_ids_holder.extend(ids)
        save("studies/geo/gds_ids.json", json.dumps({"count": len(ids), "ids": ids}), "GEO", "eutils esearch gds meningioma")
        for i in range(0, len(ids), 200):
            s = get(f"{base}/esummary.fcgi?db=gds&id={','.join(ids[i:i+200])}&retmode=json")
            save(f"studies/geo/gds_summary_{i//200:03d}.json", s, "GEO", "eutils esummary gds")
    attempt(geo, "GEO catalogue")

    def geo_full(ids):
        # pull per-series SOFT and series-matrix files from NCBI FTP under caps
        import gzip as _gz
        summaries = {}
        for fn in os.listdir(os.path.join(OUT, "studies", "geo")):
            if fn.startswith("gds_summary"):
                d = json.load(open(os.path.join(OUT, "studies", "geo", fn)))
                for k, v in d.get("result", {}).items():
                    if isinstance(v, dict) and v.get("gse"):
                        summaries[str(v["gse"])] = v
        cap_total = int(os.environ.get("GEO_MAX_TOTAL_MB", "4000")) * 1024 * 1024
        cap_file = int(os.environ.get("GEO_MAX_FILE_MB", "500")) * 1024 * 1024
        spent = 0
        for gse in sorted(set(summaries), key=lambda x: int(x)):
            if spent > cap_total:
                manifest.append({"key": None, "source": f"GEO full:{gse}", "status": "SKIPPED",
                                 "error": "total cap reached"})
                continue
            stub = f"GSE{int(gse)//1000}nnn"; acc = f"GSE{gse}"
            for kind, url in [("soft", f"https://ftp.ncbi.nlm.nih.gov/geo/series/{stub}/{acc}/soft/{acc}_family.soft.gz"),
                              ("matrix", f"https://ftp.ncbi.nlm.nih.gov/geo/series/{stub}/{acc}/matrix/{acc}_series_matrix.txt.gz")]:
                try:
                    raw = get(url, binary=True, timeout=600)
                    if len(raw) > cap_file:
                        manifest.append({"key": None, "source": f"GEO full:{acc}:{kind}", "status": "SKIPPED",
                                         "error": f"{len(raw)} bytes over per-file cap"})
                        continue
                    spent += len(raw)
                    save(f"studies/geo/full/{acc}_{kind}.gz", raw, "GEO", url)
                except Exception as e:
                    manifest.append({"key": None, "source": f"GEO full:{acc}:{kind}", "status": "FAILED",
                                     "error": f"{type(e).__name__}: {e}"[:300]})
        print("geo full spent bytes", spent, flush=True)
    attempt(lambda: geo_full(geo_ids_holder), "GEO full files")

    def gwas():
        raw = get("https://www.ebi.ac.uk/gwas/api/search/downloads/full", binary=True, timeout=900)
        save("variants/gwas_catalog/gwas_catalog_associations_full.tsv", raw, "GWAS Catalog",
             "ebi.ac.uk/gwas/api/search/downloads/full", note="full association table; meningioma rows filtered in a later step")
    def reactome_bulk():
        for fn_, url in [("UniProt2Reactome_All_Levels.txt", "https://reactome.org/download/current/UniProt2Reactome_All_Levels.txt"),
                         ("ReactomePathways.txt", "https://reactome.org/download/current/ReactomePathways.txt"),
                         ("ReactomePathwaysRelation.txt", "https://reactome.org/download/current/ReactomePathwaysRelation.txt")]:
            save(f"pathways/reactome/bulk/{fn_}", get(url, binary=True, timeout=900), "Reactome bulk", url)
    attempt(reactome_bulk, "Reactome bulk")

    def clinvar_bulk():
        for fn_, url in [("clinvar.vcf.gz", "https://ftp.ncbi.nlm.nih.gov/pub/clinvar/vcf_GRCh38/clinvar.vcf.gz"),
                         ("variant_summary.txt.gz", "https://ftp.ncbi.nlm.nih.gov/pub/clinvar/tab_delimited/variant_summary.txt.gz")]:
            raw = get(url, binary=True, timeout=1800)
            save(f"variants/clinvar/bulk/{fn_}", raw, "ClinVar FTP", url, note="full ClinVar release; panel filtering is a later step")
    attempt(clinvar_bulk, "ClinVar bulk")
    attempt(gwas, "GWAS Catalog")

def upload_b2():
    if not os.environ.get("B2_KEY_ID"):
        print("no B2 creds; local vault only"); return
    import boto3
    s3 = boto3.client("s3", endpoint_url="https://s3.us-east-005.backblazeb2.com",
                      aws_access_key_id=os.environ["B2_KEY_ID"],
                      aws_secret_access_key=os.environ["B2_APP_KEY"])
    bucket = os.environ.get("B2_BUCKET", "kilambi-research")
    for e in manifest:
        if not e.get("key"):
            continue
        local = os.path.join(OUT, e["key"][len(PREFIX) + 1:])
        with open(local, "rb") as f:
            s3.put_object(Bucket=bucket, Key=e["key"], Body=f.read(),
                          Metadata={"sha256": e["sha256"]})
        head = s3.head_object(Bucket=bucket, Key=e["key"])
        e["b2_verified"] = head["Metadata"].get("sha256") == e["sha256"]
        print("b2 ok", e["key"], e["b2_verified"], flush=True)

def main():
    os.makedirs(OUT, exist_ok=True)
    syms = genes()
    for s in syms:
        print("== gene", s, flush=True)
        per_gene(s)
        time.sleep(0.4)
    networks(syms)
    cohorts()
    os.makedirs(os.path.join(ROOT, "manifests"), exist_ok=True)
    with open(os.path.join(ROOT, "manifests", "acquisition_manifest.json"), "w") as f:
        json.dump({"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   "items": manifest}, f, indent=1)
    upload_b2()
    if os.environ.get("B2_KEY_ID"):
        try:
            import boto3
            s3 = boto3.client("s3", endpoint_url="https://s3.us-east-005.backblazeb2.com",
                              aws_access_key_id=os.environ["B2_KEY_ID"],
                              aws_secret_access_key=os.environ["B2_APP_KEY"])
            mp = os.path.join(ROOT, "manifests", "acquisition_manifest.json")
            body = open(mp, "rb").read()
            s3.put_object(Bucket=os.environ.get("B2_BUCKET", "kilambi-research"),
                          Key=f"{PREFIX}/manifests/acquisition_manifest.json", Body=body,
                          Metadata={"sha256": hashlib.sha256(body).hexdigest()})
            print("manifest uploaded to B2", flush=True)
        except Exception as e:
            print("manifest upload FAILED", e, flush=True)
    ok = sum(1 for e in manifest if e.get("key")); bad = sum(1 for e in manifest if e.get("status") == "FAILED")
    print(f"DONE items={ok} failed_steps={bad}")

if __name__ == "__main__":
    main()
