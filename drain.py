#!/usr/bin/env python3
"""Publish-relay drainer.

Runs inside the publish-relay GitHub Action. Drains the publish queue in
Backblaze B2 (bucket kilambi-research, prefix publish-queue/news/): for
each complete entry (a manifest.json plus its payload files), verify every
payload against the manifest's SHA-256, then commit the files to
arvinkil2/news on the runner and write a receipt back to the queue entry.

An entry is committed at most once: the entry id is embedded in the commit
message, and the drainer checks recent commit messages before committing.

Environment (set by the workflow):
  B2_KEY_ID, B2_APP_KEY   Actions secrets, B2 S3-compatible credentials
  NEWS_TOKEN              Actions secret, fine-grained PAT, Contents RW
                          on arvinkil2/news only
  B2_ENDPOINT             default https://s3.us-east-005.backblazeb2.com
  B2_REGION               default us-east-005
  B2_BUCKET               default kilambi-research
  QUEUE_PREFIX            default publish-queue/news/
  NEWS_REPO               default arvinkil2/news
"""

import base64
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

ENDPOINT = os.environ.get("B2_ENDPOINT", "https://s3.us-east-005.backblazeb2.com")
REGION = os.environ.get("B2_REGION", "us-east-005")
BUCKET = os.environ.get("B2_BUCKET", "kilambi-research")
PREFIX = os.environ.get("QUEUE_PREFIX", "publish-queue/news/")
NEWS_REPO = os.environ.get("NEWS_REPO", "arvinkil2/news")
MAX_ENTRIES_PER_RUN = 20
MAX_ATTEMPTS = 3
RECENT_COMMITS_TO_SCAN = 100


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        region_name=REGION,
        aws_access_key_id=os.environ["B2_KEY_ID"],
        aws_secret_access_key=os.environ["B2_APP_KEY"],
    )


def get_json(s3, key):
    obj = s3.get_object(Bucket=BUCKET, Key=key)
    return json.loads(obj["Body"].read().decode("utf-8"))


def put_json(s3, key, data):
    body = json.dumps(data, indent=2).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=key, Body=body,
                  ContentType="application/json")


def key_exists(s3, key):
    try:
        s3.head_object(Bucket=BUCKET, Key=key)
        return True
    except ClientError:
        return False


def list_entry_ids(s3):
    paginator = s3.get_paginator("list_objects_v2")
    ids = []
    for page in paginator.paginate(Bucket=BUCKET, Prefix=PREFIX,
                                   Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            ids.append(cp["Prefix"][len(PREFIX):].strip("/"))
    return sorted(ids)


def run_git(args, cwd, check=True):
    res = subprocess.run(["git"] + args, cwd=cwd, capture_output=True,
                         text=True)
    if check and res.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {res.stderr.strip()}")
    return res


def clone_news(workdir):
    token = os.environ["NEWS_TOKEN"]
    basic = base64.b64encode(f"x-access-token:{token}".encode()).decode()
    dest = os.path.join(workdir, "news")
    run_git(["clone", "--depth", str(RECENT_COMMITS_TO_SCAN),
             f"https://github.com/{NEWS_REPO}.git", dest], cwd=workdir)
    run_git(["config", "http.https://github.com/.extraheader",
             f"AUTHORIZATION: basic {basic}"], cwd=dest)
    run_git(["config", "user.name", "kilambi publish relay"], cwd=dest)
    run_git(["config", "user.email", "arvinkil2@users.noreply.github.com"],
            cwd=dest)
    return dest


def recent_entry_ids(repo_dir):
    res = run_git(["log", f"-{RECENT_COMMITS_TO_SCAN}", "--format=%B%x00"],
                  cwd=repo_dir)
    found = set()
    for msg in res.stdout.split("\x00"):
        for line in msg.splitlines():
            if line.startswith("Relay-Entry:"):
                found.add(line.split(":", 1)[1].strip())
    return found


def write_receipt(s3, entry_id, receipt):
    put_json(s3, f"{PREFIX}{entry_id}/receipt.json", receipt)


def delete_payloads(s3, entry_id, manifest):
    for f in manifest["files"]:
        s3.delete_object(Bucket=BUCKET, Key=f["b2_key"])


def process_entry(s3, entry_id, repo_dir, already_committed):
    base = f"{PREFIX}{entry_id}/"
    receipt_key = base + "receipt.json"
    receipt = {}
    if key_exists(s3, receipt_key):
        receipt = get_json(s3, receipt_key)
        if receipt.get("status") == "committed":
            return "skip-committed"
        if receipt.get("status") == "error" and \
                receipt.get("attempts", 0) >= MAX_ATTEMPTS:
            return "skip-exhausted"
    attempts = receipt.get("attempts", 0) + 1

    try:
        manifest = get_json(s3, base + "manifest.json")
    except Exception as e:
        write_receipt(s3, entry_id, {
            "status": "error", "attempts": attempts,
            "processed_at": now_iso(), "detail": f"manifest unreadable: {e}",
        })
        return "error"

    if entry_id in already_committed:
        sha = None
        res = run_git(["log", "--format=%H %B%x00", f"-{RECENT_COMMITS_TO_SCAN}"],
                      cwd=repo_dir)
        for chunk in res.stdout.split("\x00"):
            if f"Relay-Entry: {entry_id}" in chunk:
                sha = chunk.strip().split(" ", 1)[0]
                break
        write_receipt(s3, entry_id, {
            "status": "committed", "attempts": attempts,
            "processed_at": now_iso(), "commit_sha": sha,
            "detail": "entry id already present in a commit on main",
        })
        delete_payloads(s3, entry_id, manifest)
        return "committed-already"

    tmp = tempfile.mkdtemp(prefix=f"relay-{entry_id}-")
    try:
        for f in manifest["files"]:
            obj = s3.get_object(Bucket=BUCKET, Key=f["b2_key"])
            data = obj["Body"].read()
            digest = hashlib.sha256(data).hexdigest()
            if digest != f["sha256"] or len(data) != f["size"]:
                write_receipt(s3, entry_id, {
                    "status": "error", "attempts": attempts,
                    "processed_at": now_iso(),
                    "detail": f"hash mismatch on {f['path']}",
                })
                return "error"
            dest = os.path.join(repo_dir, f["path"])
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            with open(dest, "wb") as fh:
                fh.write(data)

        run_git(["add", "--"] + [f["path"] for f in manifest["files"]],
                cwd=repo_dir)
        status = run_git(["status", "--porcelain"], cwd=repo_dir)
        if not status.stdout.strip():
            write_receipt(s3, entry_id, {
                "status": "committed", "attempts": attempts,
                "processed_at": now_iso(), "commit_sha": None,
                "detail": "no changes versus main; treated as committed",
            })
            delete_payloads(s3, entry_id, manifest)
            return "committed-noop"

        message = manifest["commit_message"] + f"\n\nRelay-Entry: {entry_id}"
        run_git(["commit", "-m", message], cwd=repo_dir)
        push = run_git(["push", "origin", "main"], cwd=repo_dir, check=False)
        if push.returncode != 0:
            run_git(["pull", "--rebase", "origin", "main"], cwd=repo_dir)
            push = run_git(["push", "origin", "main"], cwd=repo_dir,
                           check=False)
            if push.returncode != 0:
                write_receipt(s3, entry_id, {
                    "status": "error", "attempts": attempts,
                    "processed_at": now_iso(),
                    "detail": f"push failed after rebase: {push.stderr.strip()[:500]}",
                })
                run_git(["reset", "--hard", "origin/main"], cwd=repo_dir)
                return "error"
        sha = run_git(["rev-parse", "HEAD"], cwd=repo_dir).stdout.strip()
        write_receipt(s3, entry_id, {
            "status": "committed", "attempts": attempts,
            "processed_at": now_iso(), "commit_sha": sha,
        })
        delete_payloads(s3, entry_id, manifest)
        already_committed.add(entry_id)
        return "committed"
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    s3 = s3_client()
    entry_ids = list_entry_ids(s3)
    print(f"queue holds {len(entry_ids)} entr(ies)")
    if not entry_ids:
        return 0
    workdir = tempfile.mkdtemp(prefix="relay-run-")
    try:
        repo_dir = clone_news(workdir)
        already = recent_entry_ids(repo_dir)
        results = {}
        for entry_id in entry_ids[:MAX_ENTRIES_PER_RUN]:
            outcome = process_entry(s3, entry_id, repo_dir, already)
            results[entry_id] = outcome
            print(f"{entry_id}: {outcome}")
        errors = [e for e, o in results.items() if o == "error"]
        if errors and len(errors) == len(results):
            return 1
        return 0
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
