#!/usr/bin/env bash
# Publish the distributions in dist/ to a private PyPI-compatible registry.
#
# Works with any registry that implements the PyPI upload API, e.g.:
#   Azure Artifacts : https://pkgs.dev.azure.com/<org>/<project>/_packaging/<feed>/pypi/upload/
#   JFrog           : https://<org>.jfrog.io/artifactory/api/pypi/<repo>
#   AWS CodeArtifact: https://<domain>-<account>.d.codeartifact.<region>.amazonaws.com/pypi/<repo>/
# (GitHub Packages has no Python registry, so it is not an option for wheels.)
#
# Environment:
#   REGISTRY_URL       upload endpoint                        (required for a real publish)
#   REGISTRY_USERNAME  user / service account (default: __token__)
#   REGISTRY_TOKEN     PAT or API key, never printed          (required for a real publish)
#   DRY_RUN=true       force a simulation. Also the default when URL or token are missing,
#                      so the pipeline can be exercised without real credentials.
set -euo pipefail

REPO_NAME="nova-private"
REGISTRY_USERNAME="${REGISTRY_USERNAME:-__token__}"

shopt -s nullglob
dists=(dist/*.whl dist/*.tar.gz)
if ((${#dists[@]} == 0)); then
  echo "error: dist/ is empty, run 'poetry build' first" >&2
  exit 1
fi

if [[ -z "${REGISTRY_URL:-}" || -z "${REGISTRY_TOKEN:-}" ]]; then
  DRY_RUN=true
fi
DRY_RUN="${DRY_RUN:-false}"

version="$(poetry version --short)"
echo "Publishing nova-spark-core ${version} to '${REPO_NAME}' (dry run: ${DRY_RUN})"
for f in "${dists[@]}"; do
  echo "  - ${f}  sha256=$(sha256sum "$f" | cut -d' ' -f1)"
done

# Repository and credentials are passed through Poetry's environment variables,
# so nothing is written to disk and the token never appears on the command line.
export POETRY_REPOSITORIES_NOVA_PRIVATE_URL="${REGISTRY_URL:-https://registry.invalid/pypi/upload/}"
export POETRY_HTTP_BASIC_NOVA_PRIVATE_USERNAME="$REGISTRY_USERNAME"
export POETRY_HTTP_BASIC_NOVA_PRIVATE_PASSWORD="${REGISTRY_TOKEN:-dry-run}"

if [[ "$DRY_RUN" == "true" ]]; then
  poetry publish --repository "$REPO_NAME" --dry-run --no-interaction
  echo "Dry run complete: nothing was uploaded."
else
  poetry publish --repository "$REPO_NAME" --no-interaction
  echo "Published nova-spark-core ${version}."
fi
