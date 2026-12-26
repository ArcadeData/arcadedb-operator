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
# Checks what hack/release.sh publishes, with a docker and a gh that only write down their calls, and a helm that packages
# but does not push. Needs helm and jq.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(dirname "$here")"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
fail=0
HELM="$(command -v helm)"
export HELM

mkdir -p "$tmp/bin" "$tmp/repo/hack"
cat > "$tmp/bin/docker" <<'EOS'
#!/usr/bin/env bash
echo "docker $*" >> "$CALLS"
if [[ "$*" == "buildx imagetools inspect"* ]]; then
  if [[ -n "$LOOKUP_ERROR" ]]; then
    echo "ERROR: $LOOKUP_ERROR" >&2
    exit 1
  fi
  labels="{\"config\":{\"Labels\":{\"org.opencontainers.image.revision\":\"$PUBLISHED\"}}}"
  echo "{\"linux/amd64\":$labels,\"linux/arm64\":$labels}"
fi
EOS
cat > "$tmp/bin/gh" <<'EOS'
#!/usr/bin/env bash
echo "gh $*" >> "$CALLS"
if [[ "$1 $2" == "release create" ]]; then
  while [[ "$1" != --notes-file ]]; do shift; done
  cp "$2" "$NOTES"
  exit
fi
case "$1 $2" in
  "run list") echo "$CI_RUNS" ;;
  "release view")
    if [[ -n "$RELEASE_ERROR" ]]; then
      echo "$RELEASE_ERROR" >&2
      exit 1
    fi
    ;;
esac
EOS
cat > "$tmp/bin/helm" <<'EOS'
#!/usr/bin/env bash
if [[ "$1" != push ]]; then
  exec "$HELM" "$@"
fi
echo "helm push $(basename "$2") $3" >> "$CALLS"
"$HELM" show chart "$2" > "$PUSHED"
exit "$PUSH_EXIT"
EOS
chmod +x "$tmp/bin/"*

# A repository of its own, whose main is the first commit.
cp "$here/release.sh" "$tmp/repo/hack/"
mkdir "$tmp/repo/charts"
cp -R "$root/charts/arcadedb-operator" "$tmp/repo/charts/"
base="$(sed -n 's/^version: *//p' "$root/charts/arcadedb-operator/Chart.yaml")"
git=(git -C "$tmp/repo" -c user.name=test -c user.email=test@example.com -c commit.gpgsign=false -c tag.gpgsign=false)
"${git[@]}" init -q
"${git[@]}" add -A
"${git[@]}" commit -q -m test
commit="$("${git[@]}" rev-parse HEAD)"
"${git[@]}" update-ref refs/remotes/origin/main HEAD
for tag in "v$base" "v$base-rc.1" v99.0.0 "v$base-beta"; do
  "${git[@]}" tag "$tag"
done

missing="docker.io/example/operator: not found"

# run NAME TAG WANT_EXIT WANT_BUILDS WANT_PUSHES WANT_RELEASES runs the script; the last three count calls. The variables
# before it set what the registries and GitHub answer.
run() {
  local name="$1" tag="$2" exit=0 got
  : > "$tmp/calls"
  PATH="$tmp/bin:$PATH" CALLS="$tmp/calls" PUSHED="$tmp/pushed" NOTES="$tmp/notes" IMAGE=example/operator CHART_REPO=oci://example/charts \
    LOOKUP_ERROR="${LOOKUP_ERROR-$missing}" PUBLISHED="${PUBLISHED-}" CI_RUNS="${CI_RUNS-1}" \
    RELEASE_ERROR="${RELEASE_ERROR-release not found}" PUSH_EXIT="${PUSH_EXIT-0}" \
    "$tmp/repo/hack/release.sh" "$tag" > "$tmp/out" 2>&1 || exit=$?
  got="$exit"
  got+=" $(grep -c "^docker buildx build --push --platform linux/amd64,linux/arm64 --tag example/operator:${tag#v} " "$tmp/calls" || true)"
  got+=" $(grep -c "^helm push arcadedb-operator-${tag#v}.tgz oci://example/charts\$" "$tmp/calls" || true)"
  got+=" $(grep -c "^gh release create $tag --verify-tag " "$tmp/calls" || true)"
  if [[ "$got" == "$3 $4 $5 $6" ]]; then
    echo "ok: $name"
  else
    echo "FAIL: $name: exit, builds, pushes, releases are $got; want $3 $4 $5 $6" >&2
    cat "$tmp/out" "$tmp/calls" >&2
    fail=1
  fi
}

# has NAME FILE PATTERN COUNT
has() {
  local count
  count="$(grep -c -- "$3" "$2" || true)"
  if [[ "$count" == "$4" ]]; then
    echo "ok: $1"
  else
    echo "FAIL: $1: $count lines match \"$3\", want $4" >&2
    cat "$2" >&2
    fail=1
  fi
}

run "a release publishes all three" "v$base" 0 1 1 1
has "it asks for a CI run of this commit on main that passed" "$tmp/calls" \
  "^gh run list --workflow ci.yml --branch main --event push --commit $commit --status success " 1
has "its image says the commit, which a second run looks for" "$tmp/calls" \
  "^docker buildx build .*--label org.opencontainers.image.revision=$commit " 1
has "its chart has the version" "$tmp/pushed" "^version: $base\$" 1
has "its chart runs the image of the version" "$tmp/pushed" "^appVersion: $base\$" 1
has "its chart is no prerelease" "$tmp/pushed" 'artifacthub.io/prerelease: "false"' 1
has "its notes update the CRDs over the fields of Helm" "$tmp/notes" "^  | kubectl apply --server-side --force-conflicts -f -\$" 1
has "its notes name the version" "$tmp/notes" "/arcadedb-operator --version $base \\\\\$" 2
has "it is no prerelease on GitHub" "$tmp/calls" "--prerelease" 0
has "latest stays with the snapshots" "$tmp/calls" "latest" 0

run "a release candidate publishes all three" "v$base-rc.1" 0 1 1 1
has "the chart of a candidate has its version" "$tmp/pushed" "^version: $base-rc.1\$" 1
has "the chart of a candidate runs its image" "$tmp/pushed" "^appVersion: $base-rc.1\$" 1
has "the chart of a candidate is a prerelease" "$tmp/pushed" 'artifacthub.io/prerelease: "true"' 1
has "a candidate is a prerelease on GitHub" "$tmp/calls" "--prerelease" 1

LOOKUP_ERROR="" PUBLISHED="$commit" run "an image of this commit is kept" "v$base" 0 0 1 1
LOOKUP_ERROR="" PUBLISHED="other" run "an image of another commit is refused" "v$base" 1 0 0 0
LOOKUP_ERROR="429 Too Many Requests" run "a failed lookup of the image publishes nothing" "v$base" 1 0 0 0
RELEASE_ERROR="" run "a released version is not published again" "v$base" 1 0 0 0
RELEASE_ERROR="HTTP 502" run "a failed lookup of the release publishes nothing" "v$base" 1 0 0 0
CI_RUNS=0 run "a commit without a CI run that passed is refused" "v$base" 1 0 0 0
PUSH_EXIT=1 run "without the chart there is no release" "v$base" 1 1 1 0
run "another version than the chart's is refused" v99.0.0 1 0 0 0
run "another form of tag is refused" "v$base-beta" 1 0 0 0

touch "$tmp/repo/changed"
run "a checkout with changes is refused" "v$base" 1 0 0 0
rm "$tmp/repo/changed"

"${git[@]}" commit -q --allow-empty -m next
run "a tag of another commit is refused" "v$base" 1 0 0 0
"${git[@]}" tag "v$base-rc.2"
run "a commit that is not on main is refused" "v$base-rc.2" 1 0 0 0

# The list of CRDs for Artifact Hub is written by hand.
for crd in "$root"/charts/arcadedb-operator/crds/*.yaml; do
  name="$(sed -n 's/^  name: //p' "$crd")"
  has "Chart.yaml lists $name" "$root/charts/arcadedb-operator/Chart.yaml" "^      name: $name\$" 1
done

exit "$fail"
