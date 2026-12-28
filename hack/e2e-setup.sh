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
# Prepares the e2e environment: a kind cluster (one control plane, three workers
# in three zones) with its own kubeconfig, the locally built operator image and
# the ArcadeDB images loaded into it, the S3 store of the backup tests, cert-manager, and the
# operator installed from the chart.
# Re-running it reuses the cluster and rolls the operator onto the rebuilt image.
#
# Environment: KIND, KIND_CLUSTER, E2E_KUBECONFIG, E2E_IMG, E2E_START_IMAGE, E2E_UPGRADE_IMAGE,
# E2E_BACKUP_IMAGE, E2E_BACKUP_UPGRADE_IMAGE, CERT_MANAGER_VERSION with CERT_MANAGER_SHA256, the SHA-256 of the
# cert-manager.yaml of that release.
set -eu

KIND=${KIND:-kind}
KIND_CLUSTER=${KIND_CLUSTER:-arcadedb-operator-e2e}
E2E_KUBECONFIG=${E2E_KUBECONFIG:?E2E_KUBECONFIG must name the kubeconfig file to write}
E2E_IMG=${E2E_IMG:-arcadedb-operator:e2e}
E2E_START_IMAGE=${E2E_START_IMAGE:-arcadedata/arcadedb:26.12.1}
E2E_UPGRADE_IMAGE=${E2E_UPGRADE_IMAGE:-arcadedata/arcadedb:27.1.1-SNAPSHOT}
E2E_BACKUP_IMAGE=${E2E_BACKUP_IMAGE:-arcadedata/arcadedb:27.1.1-SNAPSHOT}
E2E_BACKUP_UPGRADE_IMAGE=${E2E_BACKUP_UPGRADE_IMAGE:-arcadedata/arcadedb:27.1.1-SNAPSHOT-e2e}
CERT_MANAGER_VERSION=${CERT_MANAGER_VERSION:-v1.22.0}
CERT_MANAGER_SHA256=${CERT_MANAGER_SHA256:-31988d40b809e2a07393c3fbcb954601bc262fb50e2c6bfb394f8acf57a348fd}

cd "$(dirname "$0")/.."
mkdir -p "$(dirname "$E2E_KUBECONFIG")"
export KUBECONFIG="$E2E_KUBECONFIG"

if "$KIND" get clusters | grep -qx "$KIND_CLUSTER"; then
  echo "Reusing kind cluster $KIND_CLUSTER"
  "$KIND" export kubeconfig --name "$KIND_CLUSTER" --kubeconfig "$E2E_KUBECONFIG"
  # A previous run may have stopped half-way: undo its cordons and drop its namespaces.
  for node in $(kubectl get nodes -l '!node-role.kubernetes.io/control-plane' -o name); do
    kubectl uncordon "$node"
  done
  for ns in $(kubectl get namespaces -o name | grep '^namespace/e2e-' || true); do
    kubectl delete "$ns" --wait=true --timeout=5m
  done
else
  "$KIND" create cluster --name "$KIND_CLUSTER" --config test/e2e/kind-config.yaml \
    --kubeconfig "$E2E_KUBECONFIG" --wait 180s
fi

# load IMAGE: kind load docker-image fails on Docker's containerd image store for
# multi-platform images, so fall back to an archive of the node's platform only.
load() {
  if "$KIND" load docker-image --name "$KIND_CLUSTER" "$1" >/dev/null 2>&1; then
    return
  fi
  archive=$(mktemp)
  docker save --platform "linux/$(docker version -f '{{.Server.Arch}}')" -o "$archive" "$1"
  "$KIND" load image-archive --name "$KIND_CLUSTER" "$archive"
  rm -f "$archive"
}

# sha256 FILE prints the digest of a file: Linux has sha256sum, and macOS always has shasum.
sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum <"$1"
  else
    shasum -a 256 <"$1"
  fi | cut -d ' ' -f 1
}

# The rollout of the webhook does not mean that the API server trusts it: the cainjector sets its CA later. So wait
# until the API server accepts an Issuer. Not in the namespace cert-manager, which the webhook does not validate.
wait_cert_manager_webhook() {
  deadline=$(($(date +%s) + 120))
  until error=$(kubectl create --dry-run=server --request-timeout=10s -f - 2>&1 <<EOF
apiVersion: cert-manager.io/v1
kind: Issuer
metadata:
  name: webhook-check
  namespace: default
spec:
  selfSigned: {}
EOF
  ); do
    if [ "$(date +%s)" -ge "$deadline" ]; then
      echo "The cert-manager webhook does not work after 2 minutes: $error" >&2
      return 1
    fi
    sleep 2
  done
}

make docker-build IMG="$E2E_IMG"
load "$E2E_IMG"
s3_image=$(sed -n 's/^ *image: *//p' test/e2e/s3.yaml)
for image in $(printf '%s\n' "$E2E_START_IMAGE" "$E2E_UPGRADE_IMAGE" "$E2E_BACKUP_IMAGE" "$s3_image" | sort -u); do
  docker pull "$image"
  load "$image"
done
# The backup before an upgrade is tested between two images that both have the download endpoint. Only one exists
# until two releases have it, so it gets a second tag.
if [ "$E2E_BACKUP_UPGRADE_IMAGE" = "arcadedata/arcadedb:27.1.1-SNAPSHOT-e2e" ]; then
  docker tag "$E2E_BACKUP_IMAGE" "$E2E_BACKUP_UPGRADE_IMAGE"
else
  docker pull "$E2E_BACKUP_UPGRADE_IMAGE"
fi
load "$E2E_BACKUP_UPGRADE_IMAGE"

kubectl apply -f test/e2e/s3.yaml

# cert-manager for the TLS tests, from its release manifest. 1.22 supports Kubernetes 1.34 to 1.37, the node of kind 0.33.
cert_manager=$(mktemp)
trap 'rm -f "$cert_manager"' EXIT
curl -fsSL --retry 3 -o "$cert_manager" \
  "https://github.com/cert-manager/cert-manager/releases/download/$CERT_MANAGER_VERSION/cert-manager.yaml"
sum=$(sha256 "$cert_manager")
if [ "$sum" != "$CERT_MANAGER_SHA256" ]; then
  echo "cert-manager.yaml $CERT_MANAGER_VERSION has the SHA-256 '$sum', not '$CERT_MANAGER_SHA256'." \
    "Another CERT_MANAGER_VERSION needs its own CERT_MANAGER_SHA256." >&2
  exit 1
fi
kubectl apply --server-side --force-conflicts -f "$cert_manager"
for deployment in cert-manager cert-manager-cainjector cert-manager-webhook; do
  kubectl -n cert-manager rollout status "deployment/$deployment" --timeout 5m
done
wait_cert_manager_webhook

# The kind ServiceMonitor for the monitoring tests, which play Prometheus themselves.
kubectl apply --server-side --force-conflicts -f internal/controller/testdata/crds/servicemonitors.yaml

repo=${E2E_IMG%:*}
tag=${E2E_IMG##*:}
# Helm installs the CRD only on first install; apply it so a rerun gets the current one.
kubectl apply --server-side --force-conflicts -f charts/arcadedb-operator/crds
helm upgrade --install arcadedb-operator charts/arcadedb-operator \
  --namespace arcadedb-operator-system --create-namespace \
  --set image.repository="$repo" --set image.tag="$tag" --set image.pullPolicy=Never \
  --wait --timeout 5m
# The tag does not change between builds: restart so the pod runs the image just loaded.
kubectl -n arcadedb-operator-system rollout restart deployment/arcadedb-operator
kubectl -n arcadedb-operator-system rollout status deployment/arcadedb-operator --timeout 5m
kubectl -n e2e-s3 rollout status deployment/seaweedfs --timeout 5m
