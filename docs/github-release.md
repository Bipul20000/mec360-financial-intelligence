# Publishing MEC360 to GitHub

MEC360 is a synthetic, production-inspired engineering lab, not a production
financial system or an implementation of a company's proprietary policies.

## What belongs in the repository

Commit code, deterministic tests, SQL examples, documentation, environment
template, dependency declarations and lab dependency snapshot, CI workflow,
Compose definition and Makefile. The frontend HTML/CSS/JS is part of the
Python package and should be committed.

Never commit the actual root `.env`, `data/`, `secrets/`, local virtual
environments, generated images, local reference PDF, caches, databases,
logs or credential exports. They are ignored and retained on the local disk.
The public repository contains no existing dashboard metadata, snapshots,
employee credentials or cloud account configuration. Recreate those from
synthetic inputs and the setup steps in the deployment guide.

## First publish

Create an **empty** GitHub repository (private if you have not decided to
make the project public). Do not initialize it with another README. In the
project directory, run:

```sh
git init -b main
git add .
.venv/bin/python scripts/check_repository.py
git status --short
git diff --cached --stat
git diff --cached --check
make test
git commit -m "Initial release of MEC360"
git remote add origin https://github.com/YOUR_USERNAME/MEC360.git
git push -u origin main
```

Before committing, review the staged files with `git diff --cached`. The
repository check detects common credential signatures and local secrets
in both candidate working files and index blobs; it cannot prove that no
sensitive information exists. GitHub secret scanning and a second human
review are recommended. If a secret has already been committed elsewhere,
rotate it; adding an ignore rule does not erase history.

No license is included because a redistribution license is the owner's
decision. Decide whether to add one before presenting this as open source.

## Validation boundaries

GitHub Actions is configured for cloud-free validation only. It does not
exercise the live BigQuery, Spark, Airflow, Docker or Gemini deployment, which
requires separate host acceptance and the credentials described in
[deployment](deployment.md). The lab dependency snapshot is platform-specific;
CI constrains the test dependency subset without pretending to validate a
cross-platform production lock.

The existing developer virtual environment may inherit unrelated system Python
packages. If `pip check` reports a conflict in such a package, use an isolated
fresh virtual environment for release validation rather than upgrading or
removing unrelated system packages.
