#!/usr/bin/env bash
# Download the files of a finished "measure" run into results/ and note where
# they came from. The download itself stays in tmp/, which git ignores.
# usage: hack/collect-results.sh <run-id>
set -euo pipefail
cd "$(dirname "$0")/.."
id=$1
from="tmp/measure-$id"
mkdir -p "$from" results/kind results/load
gh run download "$id" -D "$from"
cp "$from"/kind-*/*.json results/kind/
for f in "$from"/load-*/*.json; do
  # first-version.json is a fixed record that every job carries along.
  [ "$(basename "$f")" = first-version.json ] || cp "$f" results/load/
done
cp "$from"/designs/designs.json results/
gh run view "$id" --json databaseId,headSha,createdAt,url >results/source.json
