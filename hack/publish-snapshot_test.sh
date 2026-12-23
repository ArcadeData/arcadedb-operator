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
# Checks which images hack/publish-snapshot.sh builds and tags, with a docker that only writes down its calls.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(dirname "$here")"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
fail=0

mkdir -p "$tmp/bin" "$tmp/repo/hack" "$tmp/repo/charts/arcadedb-operator"
cat > "$tmp/bin/docker" <<'EOF'
#!/usr/bin/env bash
echo "$*" >> "$CALLS"
if [[ "$*" == "buildx imagetools inspect"* && -n "$LOOKUP_ERROR" ]]; then
  echo "ERROR: $LOOKUP_ERROR" >&2
  exit 1
fi
EOF
chmod +x "$tmp/bin/docker"

# A repository of its own, for a commit and a chart that the test sets.
cp "$here/publish-snapshot.sh" "$tmp/repo/hack/"
cp "$root/charts/arcadedb-operator/Chart.yaml" "$tmp/repo/charts/arcadedb-operator/"
git -C "$tmp/repo" init -q
git -C "$tmp/repo" -c user.name=test -c user.email=test@example.com -c commit.gpgsign=false commit -q --allow-empty -m test
tag="example/operator:main-$(git -C "$tmp/repo" rev-parse HEAD | cut -c1-7)"

# run NAME LOOKUP_ERROR WANT_EXIT WANT_BUILDS WANT_TAGGED runs the script; the last two count calls of docker.
run() {
  local name="$1" exit=0 builds tagged
  : > "$tmp/calls"
  PATH="$tmp/bin:$PATH" CALLS="$tmp/calls" LOOKUP_ERROR="$2" IMAGE=example/operator \
    "$tmp/repo/hack/publish-snapshot.sh" > "$tmp/out" 2>&1 || exit=$?
  builds="$(grep -c "^buildx build --push --platform linux/amd64,linux/arm64 --tag $tag " "$tmp/calls" || true)"
  tagged="$(grep -c "^buildx imagetools create --tag example/operator:latest --tag example/operator:[0-9.]*-SNAPSHOT $tag\$" "$tmp/calls" || true)"
  if [[ "$exit $builds $tagged" == "$3 $4 $5" ]]; then
    echo "ok: $name"
  else
    echo "FAIL: $name: exit $exit, $builds builds, $tagged tagged; want $3, $4, $5" >&2
    cat "$tmp/out" "$tmp/calls" >&2
    fail=1
  fi
}

run "a published commit is only tagged" "" 0 0 1
run "a new commit is built and tagged" "docker.io/$tag: not found" 0 1 1
run "a failed lookup publishes nothing" "failed to do request: 429 Too Many Requests" 1 0 0
run "a missing repository or right publishes nothing" "pull access denied, repository does not exist or may require authorization" 1 0 0

sed -i.bak 's/^appVersion:.*/appVersion: "next"/' "$tmp/repo/charts/arcadedb-operator/Chart.yaml"
run "an unexpected appVersion publishes nothing" "" 1 0 0
if [[ -s "$tmp/calls" ]]; then
  echo "FAIL: docker was called with an unexpected appVersion" >&2
  fail=1
fi

exit "$fail"
