#!/usr/bin/env bash
# Deploys the healthcare_project DAB to one of its targets.
#
# Usage:
#   ./src/scripts/deploy.sh dev           # personal dev target (source-linked to this repo)
#   ./src/scripts/deploy.sh prod           # prod layout, THIS workspace (/Shared/healthcare-prod)
#   ./src/scripts/deploy.sh prod_remote    # prod layout, ANOTHER workspace (placeholders — see below)
#
# prod_remote placeholders to fill in before first use:
#   export DATABRICKS_HOST="https://<remote-workspace-url>"
#   export DATABRICKS_TOKEN="<PAT-or-token valid for that workspace>"
#   (optionally adjust root_path / permissions for that workspace in databricks.yml)
set -euo pipefail

TARGET="${1:-}"
BUNDLE_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$BUNDLE_ROOT"

case "$TARGET" in
  dev|prod)
    echo ">>> Validating target: $TARGET"
    databricks bundle validate --strict --target "$TARGET"
    echo ">>> Deploying target: $TARGET"
    databricks bundle deploy --target "$TARGET"
    ;;

  prod_remote)
    # Fail fast with a clear message if the placeholders are not set.
    # The prod_remote target sets no workspace.host on purpose: the CLI deploys to
    # whatever DATABRICKS_HOST points at, with DATABRICKS_TOKEN as the credential.
    : "${DATABRICKS_HOST:?Set DATABRICKS_HOST to the REMOTE workspace URL, e.g. export DATABRICKS_HOST=https://adb-1234567890.12.azuredatabricks.net}"
    : "${DATABRICKS_TOKEN:?Set DATABRICKS_TOKEN to a token valid for the remote workspace}"
    echo ">>> Deploying prod_remote to ${DATABRICKS_HOST} (files are copied into that workspace)"
    echo ">>> If this is wrong, press Ctrl-C now"
    sleep 3
    databricks bundle validate --strict --target prod_remote
    databricks bundle deploy --target prod_remote
    ;;

  *)
    echo "Usage: $0 <dev|prod|prod_remote>" >&2
    exit 1
    ;;
esac

echo ">>> Done: $TARGET"
