#!/usr/bin/env bash
# Build the whole lab on this computer with one command.
#
#   platform/up.sh [--mode gitsync|gitdagbundle|gitdagbundle-10repo|local] [--count 100]
#
# Steps: check the Colima VM -> kind cluster -> Gitea (local Git server) ->
# generate DAGs and push them -> Postgres -> Airflow (Helm) in the chosen mode.
# Safe to run again: each step skips or updates what already exists.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
# shellcheck source=versions.env
source "$HERE/versions.env"

MODE=gitsync
COUNT=100
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode) MODE="$2"; shift 2 ;;
    --count) COUNT="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
[[ -f "$HERE/values/mode-$MODE.yaml" ]] || { echo "no values file for mode '$MODE'" >&2; exit 2; }

log() { printf '\n==> %s\n' "$*"; }

# ---- local secrets (never committed; platform/.env is in .gitignore) -------
ENV_FILE="$HERE/.env"
if [[ ! -f "$ENV_FILE" ]]; then
  {
    echo "GITEA_USER=lab"
    echo "GITEA_PASSWORD=$(openssl rand -hex 16)"
    echo "POSTGRES_PASSWORD=$(openssl rand -hex 16)"
    echo "AIRFLOW_USER=admin"
    echo "AIRFLOW_PASSWORD=$(openssl rand -hex 12)"
  } > "$ENV_FILE"
  chmod 600 "$ENV_FILE"
fi
# shellcheck disable=SC1090
source "$ENV_FILE"

# ---- 1. Docker VM ----------------------------------------------------------
log "Checking Colima profile '$COLIMA_PROFILE'"
if ! colima status "$COLIMA_PROFILE" >/dev/null 2>&1; then
  colima start "$COLIMA_PROFILE" --cpu "$COLIMA_CPU" --memory "$COLIMA_MEMORY_GB" \
    --disk "$COLIMA_DISK_GB" --vm-type vz --mount-type virtiofs --runtime docker
fi
docker context use "colima-$COLIMA_PROFILE" >/dev/null

# ---- 2. Kubernetes cluster -------------------------------------------------
log "Kind cluster '$KIND_CLUSTER_NAME'"
if ! kind get clusters 2>/dev/null | grep -qx "$KIND_CLUSTER_NAME"; then
  kind create cluster --name "$KIND_CLUSTER_NAME" --image "$KIND_NODE_IMAGE" \
    --config "$HERE/kind-config.yaml" --wait 120s
fi
kubectl config use-context "kind-$KIND_CLUSTER_NAME" >/dev/null

log "Loading images into the cluster (no pulls during tests)"
# `kind load docker-image` fails with Docker's containerd image store on
# multi-platform images, so export one platform to an archive and load that.
NODE="$KIND_CLUSTER_NAME-control-plane"
TMP_IMAGES="$(mktemp -d)"
trap 'rm -rf "$TMP_IMAGES"' EXIT
for img in "$AIRFLOW_IMAGE" "$GIT_SYNC_IMAGE" "$POSTGRES_IMAGE" "$GITEA_IMAGE"; do
  ref="${img%%@*}"; name="${ref%:*}"; tag="${ref##*:}"
  if docker exec "$NODE" crictl images 2>/dev/null | awk '{print $1":"$2}' | grep -qE "(^|/)${name}:${tag}$"; then
    continue
  fi
  docker image inspect "$img" >/dev/null 2>&1 || docker pull -q "$img"
  docker save --platform linux/arm64 -o "$TMP_IMAGES/image.tar" "$img"
  kind load image-archive --name "$KIND_CLUSTER_NAME" "$TMP_IMAGES/image.tar" >/dev/null
  rm -f "$TMP_IMAGES/image.tar"
done

# ---- 3. Gitea --------------------------------------------------------------
log "Gitea"
sed "s|GITEA_IMAGE|$GITEA_IMAGE|" "$HERE/manifests/gitea.yaml" | kubectl apply -f - >/dev/null
kubectl -n git rollout status deploy/gitea --timeout=180s
if ! kubectl -n git exec deploy/gitea -- su git -c "gitea admin user list" 2>/dev/null | grep -qw "$GITEA_USER"; then
  kubectl -n git exec deploy/gitea -- su git -c \
    "gitea admin user create --username $GITEA_USER --password $GITEA_PASSWORD --email lab@example.invalid --admin --must-change-password=false" >/dev/null
fi
until curl -fsS "http://127.0.0.1:$GITEA_HOST_PORT/api/healthz" >/dev/null; do sleep 2; done

# ---- 4. DAG repository -----------------------------------------------------
log "Generating $COUNT DAGs and pushing them"
PUBLISH_ARGS=(--count "$COUNT")
# Test 4 variant: one repository per team as well as the shared one.
[[ "$MODE" == gitdagbundle-10repo ]] && PUBLISH_ARGS+=(--split-teams)
"$ROOT/generator/publish.sh" "${PUBLISH_ARGS[@]}"

# ---- 5. Postgres -----------------------------------------------------------
log "Postgres"
kubectl create namespace airflow --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n airflow create secret generic postgres-auth \
  --from-literal=password="$POSTGRES_PASSWORD" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n airflow create secret generic airflow-metadata \
  --from-literal=connection="postgresql+psycopg2://airflow:$POSTGRES_PASSWORD@postgres.airflow.svc.cluster.local:5432/airflow" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
sed "s|POSTGRES_IMAGE|$POSTGRES_IMAGE|" "$HERE/manifests/postgres.yaml" | kubectl apply -f - >/dev/null
kubectl -n airflow rollout status statefulset/postgres --timeout=180s

# ---- 6. Airflow ------------------------------------------------------------
log "Airflow $AIRFLOW_IMAGE, chart $AIRFLOW_CHART_VERSION, mode=$MODE"
helm repo add apache-airflow https://airflow.apache.org >/dev/null 2>&1 || true
helm upgrade --install airflow apache-airflow/airflow \
  --version "$AIRFLOW_CHART_VERSION" -n airflow \
  -f "$HERE/values/base.yaml" -f "$HERE/values/mode-$MODE.yaml" \
  --set createUserJob.defaultUser.username="$AIRFLOW_USER" \
  --set createUserJob.defaultUser.password="$AIRFLOW_PASSWORD" \
  --timeout 15m --wait

log "Ready"
echo "Airflow UI/API: http://127.0.0.1:$AIRFLOW_HOST_PORT  (user: $AIRFLOW_USER, password in platform/.env)"
echo "Gitea:          http://127.0.0.1:$GITEA_HOST_PORT"
echo "Mode:           $MODE    DAGs: $COUNT (+1 probe)"
