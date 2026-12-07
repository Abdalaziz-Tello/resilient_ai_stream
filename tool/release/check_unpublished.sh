#!/usr/bin/env bash
# Decides whether a release tag should publish to pub.dev.
#
#   tool/release/check_unpublished.sh <tag>        e.g. v2.2.0
#
# Prints `should_publish=true` or `should_publish=false` on stdout, in the
# format GitHub Actions reads from $GITHUB_OUTPUT; explanations go to stderr.
#
# - The tag must be `v` + the version in pubspec.yaml, or it fails.
# - If that exact version is already on pub.dev, it prints false and succeeds,
#   so tagging an already-published version (or re-running) is harmless.
# - If pub.dev says the version does not exist (HTTP 404), it prints true.
# - Any other answer from pub.dev fails rather than guessing.
#
# PUBSPEC (default pubspec.yaml) and PUB_HOSTED_URL (default
# https://pub.dev) can be overridden, for testing.
set -euo pipefail

tag="${1:?usage: check_unpublished.sh <tag>}"
pubspec="${PUBSPEC:-pubspec.yaml}"
host="${PUB_HOSTED_URL:-https://pub.dev}"

name="$(sed -n 's/^name:[[:space:]]*//p' "$pubspec" | head -n1 | tr -d "\"'[:space:]")"
version="$(sed -n 's/^version:[[:space:]]*//p' "$pubspec" | head -n1 | tr -d "\"'[:space:]")"
if [[ -z "$name" || -z "$version" ]]; then
  echo "::error::Could not read name and version from $pubspec." >&2
  exit 1
fi
if [[ "$tag" != "v$version" ]]; then
  echo "::error::Tag $tag does not match version $version in $pubspec (expected v$version)." >&2
  exit 1
fi

# A network failure reports status 000, which falls through to the error below.
status="$(curl --silent --output /dev/null --write-out '%{http_code}' \
  --retry 3 --retry-all-errors --max-time 30 \
  "$host/api/packages/$name/versions/$version")" || true
case "$status" in
  200)
    echo "::notice::Skipping publish: $name $version is already on pub.dev. Nothing to do." >&2
    echo "should_publish=false"
    ;;
  404)
    echo "$name $version is not on pub.dev yet; publishing." >&2
    echo "should_publish=true"
    ;;
  *)
    echo "::error::Unexpected HTTP $status from $host for $name $version; not publishing." >&2
    exit 1
    ;;
esac
