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
# Checks that hack/sync-chart-crds.sh takes the cluster-scoped resources out of the rules, and fails loudly on an
# unexpected role.yaml.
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

# rule <verb> <resource>... prints a rule of the core group.
rule() {
  printf -- '- apiGroups:\n  - ""\n  resources:\n'
  verb=$1
  shift
  printf '  - %s\n' "$@"
  printf '  verbs:\n  - %s\n' "$verb"
}
header='---\napiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata:\n  name: manager-role\nrules:\n'

# defined <name> prints what the generated _rules.tpl holds under that name.
defined() {
  awk -v start="{{- define \"$1\" -}}" '$0 == "{{- end -}}" { f = 0 } f { print } $0 == start { f = 1 }' \
    "$tmp/chart/templates/_rules.tpl"
}

expect_rules() {
  name=$1
  want=$2
  got=$(defined "$name")
  if [ "$got" = "$want" ]; then
    echo "ok: $name split"
  else
    printf 'FAIL: %s is\n%s\nwant\n%s\n' "$name" "$got" "$want" >&2
    fail=1
  fi
}

# controller-gen merges resources with the same verbs, so a rule can mix namespaced and cluster-scoped ones.
{ printf -- "$header"; rule list nodes pods; rule get persistentvolumeclaims persistentvolumes; rule watch nodes; } > "$tmp/mixed.yaml"
ROLE_FILE="$tmp/mixed.yaml" CHART_DIR="$tmp/chart" "$here/sync-chart-crds.sh"
expect_rules arcadedb-operator.rules "$(rule list pods; rule get persistentvolumeclaims)"
expect_rules arcadedb-operator.nodeRules "$(rule list nodes; rule get persistentvolumes; rule watch nodes)"

{ printf -- "$header"; rule get pods; } > "$tmp/no-nodes.yaml"
expect_failure "no rule for nodes" "$tmp/no-nodes.yaml"

exit "$fail"
