#!/usr/bin/env python3
"""Meningioma protein-depth top-up. Runs OFF-VM (GitHub Actions), after run 2.

Adds the in-depth protein and amino-acid-sequence layer to the vault:
CORUM complexes, BioGRID and IntAct curated interactions, InterPro domain
architecture per panel protein, UniProt isoform sequences, NCBI Datasets
gene reports, Ensembl per-transcript protein sequences, CCDS consensus
sequences, MobiDB disorder predictions, BindingDB and ChEMBL ligand and
activity data per panel target, GTEx median expression (healthy reference),
and PRIDE meningioma proteomics project metadata with file inventories.
Upload-as-you-go to s3://kilambi-research/meningioma/v1/topup/ with
SHA-256 metadata and HEAD verification, same contract as the main fetcher.
"""
import hashlib, json, os, time, urllib.parse, urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
OUT = os.path.join(os.getcwd(), "vault_topup")
PANEL = os.path.join(HERE, "meningioma_panel.tsv")
PREFIX = "meningioma/v1/topup"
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

def get(url, binary=False, timeout=300, data=None, headers=None):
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
    except Exception as e:
        manifest.append({"key": None, "source": label, "status": "FAILED",
                         "error": f"{type(e).__name__}: {e}"[:400],
                         "retrieved_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})
        print("FAILED", label, e, flush=True)

def genes():
    rows = []
    with open(PANEL) as f:
        next(f)
        for line in f:
            if line.strip():
                rows.append(line.split("\t")[0].strip())
    return rows

def accession(sym):
    q = urllib.parse.quote(f"gene_exact:{sym} AND organism_id:9606 AND reviewed:true")
    j = json.loads(get(f"https://rest.uniprot.org/uniprotkb/search?query={q}&format=json&size=1"))
    return j["results"][0]["primaryAccession"] if j.get("results") else None

def per_gene(sym, acc):
    if acc:
        def isoforms():
            fa = get(f"https://rest.uniprot.org/uniprotkb/{acc}.fasta?includeIsoform=true")
            save(f"sequences/uniprot_isoforms/{sym}_{acc}_isoforms.fasta", fa, "UniProt isoforms",
                 f"rest.uniprot.org/uniprotkb/{acc}.fasta?includeIsoform=true")
        attempt(isoforms, f"Isoforms:{sym}")
        def interpro():
            j = get(f"https://www.ebi.ac.uk/interpro/api/protein/uniprot/{acc}?page_size=200")
            save(f"domains/interpro/{sym}_{acc}.json", j, "InterPro", "ebi.ac.uk/interpro/api/protein")
        attempt(interpro, f"InterPro:{sym}")
        def mobidb():
            j = get(f"https://mobidb.org/api/download?acc={acc}&format=json", timeout=180)
            save(f"domains/mobidb/{sym}_{acc}.json", j, "MobiDB", "mobidb.org/api/download")
        attempt(mobidb, f"MobiDB:{sym}")
        def bindingdb():
            t = get(f"https://www.bindingdb.org/rest/getLigandsByUniprots?uniprot={acc}", timeout=300)
            save(f"ligands/bindingdb/{sym}_{acc}.tsv", t, "BindingDB", "bindingdb.org/rest/getLigandsByUniprots")
        attempt(bindingdb, f"BindingDB:{sym}")
        def chembl():
            t = json.loads(get(f"https://www.ebi.ac.uk/chembl/api/data/target/search.json?q={acc}"))
            save(f"ligands/chembl/{sym}_{acc}_target.json", json.dumps(t, indent=1), "ChEMBL", "chembl target search")
            for tgt in t.get("targets", [])[:1]:
                tid = tgt["target_chembl_id"]
                a = get(f"https://www.ebi.ac.uk/chembl/api/data/activity.json?target_chembl_id={tid}&limit=1000", timeout=600)
                save(f"ligands/chembl/{sym}_{tid}_activities.json", a, "ChEMBL", "chembl activities")
        attempt(chembl, f"ChEMBL:{sym}")
    def ncbi_datasets():
        j = get(f"https://api.ncbi.nlm.nih.gov/datasets/v2/gene/symbol/{sym}/taxon/9606")
        save(f"sequences/ncbi_datasets/{sym}.json", j, "NCBI Datasets", "datasets/v2 gene symbol")
    attempt(ncbi_datasets, f"NCBIDatasets:{sym}")
    def ensembl_proteins():
        j = json.loads(get(f"https://rest.ensembl.org/lookup/symbol/homo_sapiens/{sym}?content-type=application/json;expand=1"))
        ensg = j.get("id")
        if not ensg:
            return
        seqs = []
        for tr in j.get("Transcript", []):
            if tr.get("biotype") != "protein_coding":
                continue
            tid = tr["id"]
            try:
                fa = get(f"https://rest.ensembl.org/sequence/id/{tid}?content-type=text/x-fasta;type=protein")
                seqs.append(fa if fa.startswith(">") else f">{tid}\n{fa}")
            except Exception:
                pass
            time.sleep(0.15)
        if seqs:
            save(f"sequences/ensembl_proteins/{sym}_{ensg}.fasta", "\n".join(seqs), "Ensembl",
                 "rest.ensembl.org/sequence protein per transcript",
                 note=f"{len(seqs)} protein-coding transcripts")
    attempt(ensembl_proteins, f"EnsemblProteins:{sym}")

def bulk():
    def corum():
        raw = get("https://mips.helmholtz-muenchen.de/corum/download/allComplexes.txt.zip", binary=True, timeout=900)
        save("complexes/corum/allComplexes.txt.zip", raw, "CORUM", "corum download allComplexes")
    attempt(corum, "CORUM")
    def biogrid():
        raw = get("https://downloads.thebiogrid.org/BioGRID/Latest-Release/BIOGRID-ORGANISM-Homo_sapiens-LATEST.tab3.zip",
                  binary=True, timeout=1800)
        save("interactions/biogrid/BIOGRID-ORGANISM-Homo_sapiens-LATEST.tab3.zip", raw, "BioGRID", "downloads.thebiogrid.org")
    attempt(biogrid, "BioGRID")
    def intact():
        raw = get("https://ftp.ebi.ac.uk/pub/databases/intact/current/psimitab/intact.zip", binary=True, timeout=1800)
        if len(raw) > 2_500_000_000:
            manifest.append({"key": None, "source": "IntAct", "status": "SKIPPED", "error": "over 2.5 GB cap"})
            return
        save("interactions/intact/intact.zip", raw, "IntAct", "ftp.ebi.ac.uk intact psimitab")
    attempt(intact, "IntAct")
    def ccds():
        base = "https://ftp.ncbi.nlm.nih.gov/pub/CCDS/current_human"
        for fn_ in ["CCDS.current.txt", "CCDS_protein.current.fasta.gz", "CCDS_nucleotide.current.fasta.gz"]:
            save(f"sequences/ccds/{fn_}", get(f"{base}/{fn_}", binary=True, timeout=900), "CCDS", f"{base}/{fn_}")
    attempt(ccds, "CCDS")
    def gtex():
        url = "https://storage.googleapis.com/adult-gtex/bulk-gex/v8/rna-seq/GTEx_Analysis_2017-06-05_v8_RNASeQCv1.1.9_gene_median_tpm.gct.gz"
        save("expression/gtex/gene_median_tpm_v8.gct.gz", get(url, binary=True, timeout=900), "GTEx", url,
             note="median TPM per tissue, healthy reference; GTEx has brain regions, no meninges")
    attempt(gtex, "GTEx")
    def pride():
        j = get("https://www.ebi.ac.uk/pride/ws/archive/v2/search/projects?keyword=meningioma&pageSize=100")
        save("proteomics/pride/meningioma_projects.json", j, "PRIDE", "pride ws archive v2 search",
             note="project metadata and inventory only; raw MS files are named in the manifest as a gap, not pulled")
        try:
            projs = json.loads(j).get("_embedded", {}).get("projects", [])
        except Exception:
            projs = []
        for p in projs[:25]:
            pxd = p.get("accession")
            if not pxd:
                continue
            attempt(lambda pxd=pxd: save(f"proteomics/pride/{pxd}_files.json",
                    get(f"https://www.ebi.ac.uk/pride/ws/archive/v2/projects/{pxd}/files?pageSize=200"),
                    "PRIDE", f"pride files {pxd}"), f"PRIDE files:{pxd}")
    attempt(pride, "PRIDE")

def main():
    os.makedirs(OUT, exist_ok=True)
    syms = genes()
    for s in syms:
        print("== gene", s, flush=True)
        acc = None
        try:
            acc = accession(s)
        except Exception as e:
            print("FAILED accession", s, e, flush=True)
        per_gene(s, acc)
        time.sleep(0.3)
    bulk()
    os.makedirs(os.path.join(ROOT, "manifests"), exist_ok=True)
    mpath = os.path.join(ROOT, "manifests", "topup_manifest.json")
    with open(mpath, "w") as f:
        json.dump({"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   "items": manifest}, f, indent=1)
    c = s3client()
    if c is not None:
        body = open(mpath, "rb").read()
        c.put_object(Bucket=os.environ.get("B2_BUCKET", "kilambi-research"),
                     Key=f"{PREFIX}/manifests/topup_manifest.json", Body=body,
                     Metadata={"sha256": hashlib.sha256(body).hexdigest()})
        print("topup manifest uploaded to B2", flush=True)
    ok = sum(1 for e in manifest if e.get("key")); bad = sum(1 for e in manifest if e.get("status") in ("FAILED", "SKIPPED"))
    print(f"DONE items={ok} failed_or_skipped={bad}", flush=True)

if __name__ == "__main__":
    main()
