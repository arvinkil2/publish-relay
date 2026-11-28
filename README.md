# publish-relay

A small GitHub Actions relay that commits prepared files to
`arvinkil2/news`. It exists because the publishing machine's route to
the GitHub API drops connections for hours at a time, while a workflow
runs on GitHub's own network and has no such problem.

## How it works

1. A news job on the publishing machine enqueues an entry into
   Backblaze B2 (bucket `kilambi-research`, prefix
   `publish-queue/news/<entry_id>/`): the payload files plus a
   `manifest.json` carrying each file's repo path, size, and SHA-256.
   The manifest is uploaded last, so its presence means a complete
   entry.
2. The `publish-relay-drain` workflow runs every five minutes (and on
   manual dispatch). `drain.py` lists the queue, verifies every payload
   against its manifest hash, clones the news repo, commits the files
   with the entry id in the commit message, and pushes.
3. The drainer writes `receipt.json` beside the manifest (status,
   commit SHA, timestamp) and deletes the payloads. The watchdog on the
   publishing machine reads receipts to confirm each publish landed.

An entry is committed at most once: the drainer scans recent commit
messages for the entry id before committing. A file whose hash does not
match its manifest is never committed; the entry gets an error receipt
and is retried on later runs, up to three attempts.

## Secrets

Set in this repository's Actions secrets, never in code:

- `NEWS_TOKEN`: a fine-grained personal access token scoped to
  `arvinkil2/news` only, Contents read and write.
- `B2_KEY_ID`, `B2_APP_KEY`: a Backblaze application key scoped to the
  `kilambi-research` bucket, read and write.

## Safety

This repository is public so Actions minutes are free. The workflow
triggers only on schedule and manual dispatch; there are deliberately
no pull request triggers, so no untrusted code can ever run with the
secrets.
