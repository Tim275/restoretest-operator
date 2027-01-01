#!/usr/bin/env bash
# installs what the tests need into the current cluster: setup.sh postgres mariadb velero
set -euo pipefail
cd "$(dirname "$0")"

cert_manager=v1.22.0
cnpg=1.30.2
barman=v0.16.0
mariadb=26.10.2
snapshotter=v8.7.1
hostpath=v1.19.0
velero_chart=12.2.6

github=https://github.com

retry() { # webhooks need a moment until they answer
  for _ in {1..12}; do "$@" && return; sleep 5; done
  return 1
}

object_store() {
  kubectl apply --server-side -f "$github/cert-manager/cert-manager/releases/download/$cert_manager/cert-manager.yaml"
  kubectl -n cert-manager rollout status deploy --timeout=3m
  retry kubectl apply -k "$github/cloudnative-pg/plugin-barman-cloud/hack/object-store?ref=$barman"
  kubectl rollout status deploy/object-store deploy/s3-client --timeout=3m
}

postgres() {
  object_store
  kubectl apply --server-side -f "$github/cloudnative-pg/cloudnative-pg/releases/download/v$cnpg/cnpg-$cnpg.yaml"
  retry kubectl apply --server-side -f "$github/cloudnative-pg/plugin-barman-cloud/releases/download/$barman/manifest.yaml"
  kubectl -n cnpg-system rollout status deploy --timeout=3m
}

mariadb() {
  local charts=$github/mariadb-operator/mariadb-operator/releases/download
  helm upgrade --install mariadb-operator-crds "$charts/mariadb-operator-crds-$mariadb/mariadb-operator-crds-$mariadb.tgz"
  helm upgrade --install mariadb-operator "$charts/mariadb-operator-$mariadb/mariadb-operator-$mariadb.tgz" \
    --namespace mariadb-operator --create-namespace --wait --timeout 3m
}

velero() {
  object_store
  kubectl apply --server-side -k "$github/kubernetes-csi/external-snapshotter/client/config/crd?ref=$snapshotter"
  kubectl apply -k "$github/kubernetes-csi/external-snapshotter/deploy/kubernetes/snapshot-controller?ref=$snapshotter"
  local driver
  driver=$(mktemp -d)
  git clone --quiet --depth 1 --branch "$hostpath" "$github/kubernetes-csi/csi-driver-host-path" "$driver"
  "$driver/deploy/kubernetes-latest/deploy.sh"

  kubectl exec deploy/s3-client -- aws s3 mb s3://velero
  local id key
  id=$(kubectl get secret object-store -o jsonpath='{.data.ACCESS_KEY_ID}' | base64 -d)
  key=$(kubectl get secret object-store -o jsonpath='{.data.ACCESS_SECRET_KEY}' | base64 -d)
  kubectl create namespace velero
  kubectl -n velero create secret generic velero \
    --from-literal=cloud="$(printf '[default]\naws_access_key_id=%s\naws_secret_access_key=%s\n' "$id" "$key")"
  helm upgrade --install velero "$github/vmware-tanzu/helm-charts/releases/download/velero-$velero_chart/velero-$velero_chart.tgz" \
    --namespace velero --values testdata/velero-values.yaml --wait --timeout 5m
}

for part in "$@"; do "$part"; done
