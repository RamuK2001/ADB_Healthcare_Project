# Healthcare Project — Deployment Process

**Declarative Automation Bundle (DAB) • GitHub Actions CI/CD • dev / prod environments**

This document describes the current deployment setup of the `healthcare_project` bundle: the bundle configuration, the repository folder structure, the environments, and the end-to-end deployment process from feature branch to production. It reflects the setup as it stands today (verified by live deployments), not future design.

## 1. Overview

All deployable resources are defined as code in a Declarative Automation Bundle at the root of the Git repository. Two GitHub Actions workflows turn Git events into automatic deployments:

* Every push to **`dev`** (PR merges and direct commits) deploys the **dev** target.
* Every push to **`main`** deploys the **prod** target.

The platform destination of each target is fixed; only the code changes as branches move. Currently both environments deploy to the same Databricks workspace, but into separate locations with separate resource identities, so dev and prod never interfere.

## 2. Current Setup

| Item | Value |
| --- | --- |
| Git repository | https://github.com/RamuK2001/ADB_Healthcare_Project.git |
| Workspace Git folder | /Repos/ramukarnati2001@gmail.com/ADB_Healthcare_Project |
| Bundle name | `healthcare_project` |
| Bundle root file | `databricks.yml` (repo root) |
| Workflow host | https://dbc-14ff5da0-198c.cloud.databricks.com (set in workflow `env`, not secret) |
| CI authentication | GitHub repo Actions secret `DATABRICKS_TOKEN` (a Databricks PAT; shared by both workflows) |
| Default branch (intended) | `dev` — feature work merges here first; `main` stays production-ready |

### 2.1 Environments and destinations

| Environment | Bundle target | Mode | Landing location in the workspace | Deployed job |
| --- | --- | --- | --- | --- |
| dev | `dev` (default target) | development | Personal folder of the deploying user: `/Users/<user>/.bundle/healthcare_project/dev` | `[dev <user>] Healthcare Extraction Cycle` (id 291809646006703) |
| prod | `prod` | production | `/Shared/healthcare-prod/healthcare_project` (shared, group `users` has CAN_MANAGE) | `Healthcare Extraction Cycle` (id 258160696937759) |

Because CI deploys with the same PAT for both targets, the dev bundle lands in the PAT owner's personal folder — keeping dev fully isolated from the shared prod location.

The prod target deliberately sets no `workspace.host`: it deploys to whatever the ambient credentials point at. Deploying prod to a *different* workspace requires only exporting `DATABRICKS_HOST` / `DATABRICKS_TOKEN` for that workspace (see §6.4); the same is true for the CI workflow by changing its `env.DATABRICKS_HOST` and secret token.

## 3. Bundle Configuration (databricks.yml)

The bundle defines three variables that parameterize every resource:

| Variable | dev value | prod value | Purpose |
| --- | --- | --- | --- |
| `catalog` | `healthcare_dev` | `healthcare_prod` | Unity Catalog for deployed resources |
| `schema` | `default` | `default` | Schema for deployed resources |
| `warehouse_id` | lookup: warehouse "Serverless Starter Warehouse" (id 9de6e5f4b83afcef) | same | SQL warehouse for future query/dashboard resources |

The bundle includes resource definitions from:

* `resources/jobs/*.yml` — currently `healthcare_extraction_cycle.job.yml`
* `resources/pipelines/*.yml` — reserved for future Spark Declarative Pipeline resources (none yet)

Target-specific behavior:

* **dev** — `mode: development`, default target. Deployments are source-linked: the job's notebook tasks reference the files in the Git folder directly, no file copies, and the job name carries a `[dev <user>]` prefix with a `dev` tag. Development-mode presets pause job triggers (no accidental schedules) and cap concurrent runs at 4.
* **prod** — `mode: production`, `root_path: /Shared/healthcare-prod/healthcare_project`, `group_name: users` with `CAN_MANAGE`. Deployments copy all source files into the target root and the job tasks reference those copies, so prod runs from an immutable snapshot of the merged code.

## 4. Repository Folder Structure

```
ADB_Healthcare_Project/
├── databricks.yml                      # Bundle definition: variables + dev/prod targets
├── docs/
│   └── Deployment_Process.md           # This document
├── skills/
│   └── databricks-pyspark-best-practices/
│       └── SKILL.md                    # Project coding standards (8 rules + review rubric)
├── .github/workflows/
│   ├── deploy.yml                      # Deploy prod  — on push to main (+ manual dispatch)
│   └── deploy-dev.yml                  # Deploy dev  — on push to dev (+ manual dispatch)
├── resources/
│   ├── jobs/
│   │   └── healthcare_extraction_cycle.job.yml   # The deployed Lakeflow Job
│   └── pipelines/                      # Reserved for future SDP resources
└── src/
    ├── notebooks/
    │   ├── source-data/                # FHIR fetch + synthetic RDS / S3 generators
    │   ├── extraction/                # PostgreSQL + S3 source-to-landing extractors
    │   └── Ad-Hoc/                     # KPI analysis, reset and other operational notebooks
    └── scripts/
        └── deploy.sh                   # Local deployment helper (web terminal)
```

Notebook and script files are stored in source format (`.py`), which keeps diffs reviewable in Git. Only files referenced by bundle resources are deployed — the rest (docs, skills) simply live in the repo.

## 5. The Deployed Resource

The bundle currently deploys one Lakeflow Job, `healthcare_extraction_cycle`, which chains the five source notebooks in the validated run order (each task a notebook task with explicit `depends_on`):

```
fetch_fhir  →  generate_rds  →  extract_postgres  →  generate_s3  →  extract_s3
```

It is run manually (each run creates new source rows and lands new batches — no schedule by design). The design overview describes the full future job inventory (ingestion, Bronze→Silver, Silver→Gold, housekeeping); those jobs are not yet part of the bundle and will be added as resources under `resources/jobs/` with the same deployment flow described below.

## 6. Deployment Process

### 6.1 Day-to-day flow

1. **Feature branch** — create a branch off the latest `dev` for each change.
2. **Pull request into `dev`** — open a PR, review the diff, and merge. The merge push to `dev` automatically triggers the **Deploy dev** workflow, which validates and deploys the dev target into the developer's personal folder. Verify the change in the dev job (or run it) before promoting.
3. **Promote to production** — open a PR from `dev` into `main` and merge. The push to `main` automatically triggers the **Deploy prod** workflow, which validates and deploys the prod target to `/Shared/healthcare-prod/healthcare_project`.

Direct commits to `dev` deploy exactly like merges do; direct commits to `main` are possible but the PR flow is the intended path.

### 6.2 What each workflow does

Both workflows are structurally identical (only the target, concurrency group, and landing location differ):

1. `actions/checkout@v4` — checks out the branch.
2. `databricks/setup-cli@main` — installs the Databricks CLI on the runner.
3. `databricks bundle validate --strict --target <dev|prod>` — full strict validation; the deploy does not run if validation fails.
4. `databricks bundle deploy --target <dev|prod>` — deploys the target with the `DATABRICKS_TOKEN` secret.

Safety characteristics:

* **Validate before deploy** — `--strict` catches schema/layout errors before anything is deployed.
* **Queued concurrency** — one deploy at a time per environment (`prod-deploy` / `dev-deploy` concurrency groups, `cancel-in-progress: false`); overlapping pushes queue instead of racing.
* **Least read permissions** — workflows hold only `contents: read`; deploys authenticate with the single PAT secret.
* **Idempotent deploys** — re-deploying unchanged code is a safe no-op (the bundle only updates resources whose definitions changed).

### 6.3 What a deploy changes

* **dev deploy** — source-linked: the job's tasks point straight at the notebooks in the Git folder, so after a `git pull` the dev job immediately reflects the merged code. Bundle state lives under `/Users/<user>/.bundle/healthcare_project/dev`.
* **prod deploy** — copies the referenced source files into `/Shared/healthcare-prod/healthcare_project/files/` and the job references those copies, so prod is pinned to the exact commit deployed. Bundle state lives under `/Shared/healthcare-prod/healthcare_project/state/`.

### 6.4 Local deployment helper (optional)

`src/scripts/deploy.sh` reproduces a workflow deploy from the workspace web terminal (where the CLI is preinstalled and authenticates as the current user):

* `bash src/scripts/deploy.sh dev` — validate + deploy the dev target.
* `bash src/scripts/deploy.sh prod` — validate + deploy the prod target. The script prints the destination workspace and landing zone first, waits 3 seconds (cancel window), and fail-fasts if `DATABRICKS_HOST` is set without a matching `DATABRICKS_TOKEN` — because prod deploys to whatever the ambient credentials point at.

To deploy prod to another workspace, export `DATABRICKS_HOST=https://<remote-workspace-url>` and `DATABRICKS_TOKEN=<token valid there>` and run the script (also review the prod target's `root_path` and permission group for that workspace).

## 7. Verifying a Deployment

The most reliable in-workspace evidence of a successful CI deploy is the bundle state metadata, which every deploy advances:

* dev: `/Users/<user>/.bundle/healthcare_project/dev/state/metadata.json` — records the deployed branch and commit (e.g. `dev @ 2d1effb`).
* prod: `/Shared/healthcare-prod/healthcare_project/state/metadata.json` — records the deployed branch and commit.

Caveat: the Jobs API's `updated_time` is *not* reliable evidence — when a deploy makes no change to a job's settings, the CLI skips the update entirely and `updated_time` stays null even though the deploy succeeded. Read the state metadata (or the job's settings) instead.

## 8. AI-Assisted PR Review Agent (Complementary)

Outside the core deployment flow, an AI reviewer automatically posts a review summary on every pull request into `main` or `dev` (workflow `.github/workflows/pr-review.yml`, script `src/scripts/summarize_pr.py`). It fetches the PR diff, sends it with the project's coding standards (the `skills/databricks-pyspark-best-practices` skill — Spark Connect compatibility, native expressions over UDFs, distributed I/O, incremental idempotent ingestion, secrets handling, naming/style, error handling, DAB conventions) to a Databricks AI Gateway model service, and posts a concise comment: what the PR does, key changes, and 1–5 focus points with rule-cited findings. Re-runs update the same comment instead of spamming new ones, and conflicted PRs are handled by checking out the PR head explicitly.

What it adds on top of the deployment flow:

* **Standards enforced at review time** — every PySpark/Python/SQL/YAML diff is judged against the same written coding standards, so quality is consistent regardless of who reviews.
* **Catches issues before they deploy** — the review runs when the PR is opened, before any merge triggers a deployment; problems surface while they are still cheap to fix.
* **Security and secrets checks** — the standards explicitly forbid plaintext credentials, driver-side data round trips, and Spark Connect-incompatible code, and the reviewer flags violations.
* **Onboarding and learning aid** — rule-cited findings double as explanations, teaching the project's conventions instead of just enforcing them.
* **Consistency with zero ceremony** — reviews happen automatically on every PR (including dev PRs) with no manual step; the human reviewer keeps full merge authority — the agent is advisory and can never merge or deploy on its own.

## 9. Document Status

Current-state documentation, verified against live deployments (dev state at `dev @ 2d1effb`, prod state at `main @ 7961928`, PR #11 end-to-end loop test). Update this document whenever the bundle structure, workflow triggers, or environment destinations change.
