#!/usr/bin/env bash
# Reproduce the release job locally with no side effects:
# runs on a throwaway clone of the committed history, never pushes,
# and publishes with `poetry publish --dry-run`.
set -euo pipefail

PSR_VERSION="${PSR_VERSION:-10.7.0}"
if command -v semantic-release >/dev/null 2>&1; then
  psr=(semantic-release)
else
  psr=(pipx run --spec "python-semantic-release==${PSR_VERSION}" semantic-release)
fi

project_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
repo_root="$(git -C "$project_dir" rev-parse --show-toplevel)"
prefix="$(git -C "$project_dir" rev-parse --show-prefix)" # "nova-spark-core/" in the monorepo
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

git clone --quiet "$repo_root" "$work/repo"
cd "$work/repo/$prefix"
git config user.name "release-simulation"
git config user.email "release-simulation@example.com"

echo "==> Last released version: $("${psr[@]}" version --print-last-released 2>/dev/null)"

# Same command as the CI job; outputs are captured exactly like in GitHub Actions.
export GITHUB_OUTPUT="$work/outputs"
: >"$GITHUB_OUTPUT"
"${psr[@]}" version --no-push --no-vcs-release >/dev/null 2>&1

released="$(sed -n 's/^released=//p' "$GITHUB_OUTPUT")"
if [[ "$released" != "true" ]]; then
  echo "==> No releasable commits since the last tag: nothing to do."
  exit 0
fi
version="$(sed -n 's/^version=//p' "$GITHUB_OUTPUT")"
echo "==> Next version: ${version}"
git log --oneline --decorate -1

echo "==> poetry build"
poetry build --quiet
ls -1 dist/

echo "==> Publish (dry run)"
DRY_RUN=true ./scripts/publish.sh

echo "==> CHANGELOG entry"
sed -n "/^## v${version}/,/^---/p" CHANGELOG.md
