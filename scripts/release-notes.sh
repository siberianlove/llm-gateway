#!/usr/bin/env bash
# Generate the GitHub release notes body for .github/workflows/release.yml.
#
# Usage: release-notes.sh TAG PREV_TAG DIST_DIR OUT_FILE
#
#   TAG       release tag being published (e.g. v0.3.0)
#   PREV_TAG  previous release tag ("" for the first release)
#   DIST_DIR  directory holding SHA256SUMS.txt next to the release assets
#   OUT_FILE  where to write the notes body (markdown)
#
# Sections: "What's changed" (commits since PREV_TAG + compare link),
# embedded SHA-256 checksums, verification hint, attestation hint.
set -euo pipefail

tag="$1"
prev="$2"
dist="$3"
out="$4"
repo="${GITHUB_REPOSITORY:-siberianlove/llm-gateway}"

{
  echo "## What's changed"
  echo
  if [ -n "$prev" ]; then
    git log --no-merges --pretty=format:'- %s (%h)' "${prev}..${tag}"
    echo
    echo
    echo "**Full Changelog**: https://github.com/$repo/compare/${prev}...${tag}"
  else
    echo "- Initial release"
  fi
  echo
  echo
  echo "## Checksums (SHA-256)"
  echo
  echo '```text'
  cat "$dist/SHA256SUMS.txt"
  echo '```'
  echo
  echo "Verify after downloading \`SHA256SUMS.txt\`: \`sha256sum -c SHA256SUMS.txt\` (macOS: \`shasum -a 256 -c SHA256SUMS.txt\`)."
  echo
  echo "Release assets carry [build provenance attestations](https://docs.github.com/en/actions/security-for-github-actions/using-artifact-attestations-to-establish-provenance-for-builds): \`gh attestation verify <file> -R $repo\`."
} > "$out"