#!/usr/bin/env bash
#
# Copyright 2026 Arcade Data Ltd.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Releases the version of a tag, v1.2.3 or v1.2.3-rc.1: the operator image for amd64 and arm64, then the chart, then the
# release on GitHub. The commit must be on main, with a CI run there that passed, and Chart.yaml must have the version 1.2.3.
# The tag latest of the image is not touched: it belongs to the snapshots.
#
# The release on GitHub comes last, and a version that has one is never published again. After a failure halfway, run it
# again: an image of this version is kept when it was built from this commit, and refused when it was not.
#
# Usage: hack/release.sh TAG. Needs a buildx builder for more than one platform, helm, jq, gh, and logins to both registries.
#
# IMAGE       the repository of the image, arcadedata/arcadedb-operator by default
# CHART_REPO  the parent of the chart, oci://ghcr.io/arcadedata/charts by default
# PLATFORMS   linux/amd64,linux/arm64 by default
set -euo pipefail

cd "$(dirname "$0")/.."

fail() {
  echo "$*" >&2
  exit 1
}

tag="${1:-}"
image="${IMAGE:-arcadedata/arcadedb-operator}"
chart_repo="${CHART_REPO:-oci://ghcr.io/arcadedata/charts}"
platforms="${PLATFORMS:-linux/amd64,linux/arm64}"
source_url="https://github.com/ArcadeData/arcadedb-operator"

[[ "$tag" =~ ^v([0-9]+\.[0-9]+\.[0-9]+)(-rc\.[0-9]+)?$ ]] || fail "unexpected tag \"$tag\": want v1.2.3 or v1.2.3-rc.1"
base="${BASH_REMATCH[1]}"
candidate="${BASH_REMATCH[2]}"
version="${tag#v}"

for field in version appVersion; do
  found="$(sed -n "s/^$field: *\"\{0,1\}\([^\"]*\)\"\{0,1\} *\$/\1/p" charts/arcadedb-operator/Chart.yaml)"
  [[ "$found" == "$base" ]] || fail "the $field in Chart.yaml is \"$found\", not $base"
done

commit="$(git rev-parse HEAD)"
[[ "$(git rev-parse "$tag^{commit}")" == "$commit" ]] || fail "$tag is not the commit that is checked out"
[[ -z "$(git status --porcelain)" ]] || fail "the checkout has changes that are not committed"
git merge-base --is-ancestor "$commit" origin/main || fail "$tag is not on main"
passed="$(gh run list --workflow ci.yml --branch main --event push --commit "$commit" --status success \
  --json databaseId --jq length)"
[[ "$passed" -gt 0 ]] || fail "no CI run of $commit on main has passed"

if found="$(gh release view "$tag" 2>&1)"; then
  fail "$tag is released already"
elif [[ "$found" != *"release not found"* ]]; then
  fail "cannot look up the release $tag: $found"
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# The chart first, so that one that cannot be packaged publishes nothing.
cp -R charts/arcadedb-operator "$work/"
if [[ -n "$candidate" ]]; then
  sed -i.bak 's|^\( *artifacthub.io/prerelease:\).*|\1 "true"|' "$work/arcadedb-operator/Chart.yaml"
  rm "$work/arcadedb-operator/Chart.yaml.bak"
fi
helm package "$work/arcadedb-operator" --version "$version" --app-version "$version" --destination "$work"

if found="$(docker buildx imagetools inspect "$image:$version" --format '{{json .Image}}' 2>&1)"; then
  revision="$(jq -r '[.[].config.Labels["org.opencontainers.image.revision"]] | unique | join(" ")' <<< "$found")"
  [[ "$revision" == "$commit" ]] || fail "$image:$version exists and was built from \"$revision\", not from $commit"
  echo "$image:$version is published already"
elif [[ "$found" != *": not found"* ]]; then
  # Not known whether it is published: a build could replace a released image.
  fail "cannot look up $image:$version: $found"
else
  docker buildx build --push --platform "$platforms" --tag "$image:$version" \
    --label "org.opencontainers.image.source=$source_url" \
    --label "org.opencontainers.image.revision=$commit" \
    --label "org.opencontainers.image.version=$version" \
    .
fi

helm push "$work/arcadedb-operator-$version.tgz" "$chart_repo"

cat > "$work/notes.md" <<NOTES
Install:

\`\`\`sh
helm install arcadedb-operator $chart_repo/arcadedb-operator --version $version \\
  -n arcadedb-operator --create-namespace
\`\`\`

Upgrade, with the CRDs first, as Helm does not update them:

\`\`\`sh
helm show crds $chart_repo/arcadedb-operator --version $version \\
  | kubectl apply --server-side --force-conflicts -f -
helm upgrade arcadedb-operator $chart_repo/arcadedb-operator --version $version -n arcadedb-operator
\`\`\`

Image: \`$image:$version\`, for amd64 and arm64.

Minimum ArcadeDB version: 26.12.1 for clusters and restores, 27.1.1 for backups and encrypted replication.
NOTES

release=(gh release create "$tag" --verify-tag --title "$tag" --notes-file "$work/notes.md" --generate-notes)
if [[ -n "$candidate" ]]; then
  release+=(--prerelease)
fi
"${release[@]}"
echo "Released $version"
