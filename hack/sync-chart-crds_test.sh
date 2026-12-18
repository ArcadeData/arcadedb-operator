#!/bin/sh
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
#
# Checks that hack/sync-chart-crds.sh fails loudly on an unexpected role.yaml.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail=0

expect_failure() {
  name=$1
  file=$2
  if ROLE_FILE="$file" CHART_DIR="$tmp/chart" "$here/sync-chart-crds.sh" >/dev/null 2>&1; then
    echo "FAIL: $name was accepted" >&2
    fail=1
  else
    echo "ok: $name rejected"
  fi
}

cp "$root/config/rbac/role.yaml" "$tmp/ok.yaml"
if ROLE_FILE="$tmp/ok.yaml" CHART_DIR="$tmp/chart" "$here/sync-chart-crds.sh"; then
  echo "ok: valid role.yaml accepted"
else
  echo "FAIL: valid role.yaml rejected" >&2
  fail=1
fi

{ cat "$root/config/rbac/role.yaml"; printf -- '---\napiVersion: rbac.authorization.k8s.io/v1\nkind: Role\nmetadata:\n  name: extra\nrules:\n- apiGroups:\n  - ""\n  resources:\n  - nodes\n  verbs:\n  - delete\n'; } > "$tmp/two-docs.yaml"
expect_failure "a second document" "$tmp/two-docs.yaml"

printf -- '---\napiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata:\n  name: manager-role\nrules: []\n' > "$tmp/empty.yaml"
expect_failure "rules: []" "$tmp/empty.yaml"

sed 's/^kind: ClusterRole$/kind: Role/' "$root/config/rbac/role.yaml" > "$tmp/role-kind.yaml"
expect_failure "kind Role" "$tmp/role-kind.yaml"

exit "$fail"
