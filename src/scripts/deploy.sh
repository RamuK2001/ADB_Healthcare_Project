#!/usr/bin/env bash
# Deploys the healthcare_project DAB to one of its targets.
#
# Usage:
#   ./src/scripts/deploy.sh dev    # personal dev target (source-linked to this repo)
#   ./src/scripts/deploy.sh prod   # prod target — deploys to whatever your CLI points at
#
# The prod target sets no workspace.host, so the CLI deploys to DATABRICKS_HOST when it is
# set and to your default (this) workspace otherwise. To deploy prod to ANOTHER workspace:
#   export DATABRICKS_HOST="https://<remote-workspace-url>"
#   export DATABRICKS_TOKEN="<PAT-or-token valid for that workspace>"
#   ./src/scripts/deploy.sh prod
# (optionally adjust root_path / permissions for that workspace in databricks.yml)
set -euo pipefail

TARGET="${1:-}"
BUNDLE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$BUNDLE_ROOT"

case "$TARGET" in
  dev)
    echo ">>> Validating target: dev"
    databricks bundle validate --strict --target dev
    echo ">>> Deploying target: dev"
    databricks bundle deploy --target dev
    ;;

  prod)
    # prod deploys to whatever your CLI points at: DATABRICKS_HOST if set, otherwise your
    # default (this) workspace. Guard: always show the destination before deploying, and
    # fail fast if DATABRICKS_HOST is set without a token for it.
    if [ -n "${DATABRICKS_HOST:-}" ]; then
      : "${DATABRICKS_TOKEN:?DATABRICKS_HOST is set to ${DATABRICKS_HOST} but DATABRICKS_TOKEN is not — export a token valid for that workspace}"
      DEST="${DATABRICKS_HOST} (remote workspace)"
    else
      DEST="your default workspace (this one — set DATABRICKS_HOST + DATABRICKS_TOKEN to target another workspace)"
    fi
    echo ">>> Deploying prod to: ${DEST}"
    echo ">>> Landing zone: /Shared/healthcare-prod/healthcare_project"
    echo ">>> If this is wrong, press Ctrl-C now"
    sleep 3
    databricks bundle validate --strict --target prod
    databricks bundle deploy --target prod
    ;;

  *)
    echo "Usage: $0 <dev|prod>" >&2
    exit 1
    ;;
esac

echo ">>> Done: $TARGET"
