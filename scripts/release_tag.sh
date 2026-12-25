#!/usr/bin/env bash
# release_tag.sh v0.10.0 SHA: fails unless the tag on GitHub still points to the commit SHA (release.yml).
set -euo pipefail
tag=$1 sha=$2
# The commit of an annotated tag is its peeled line (^{}); a lightweight tag has none.
now=$(git ls-remote --tags origin "$tag" "$tag^{}" | awk -v ref="refs/tags/$tag" '$2 == ref "^{}" { peeled = $1 } $2 == ref { direct = $1 } END { print (peeled ? peeled : direct) }')
if [ "$now" != "$sha" ]; then
  echo "::error::tag $tag moved from $sha to ${now:-nothing} during the release"
  exit 1
fi
