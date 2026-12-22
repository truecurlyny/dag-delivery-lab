#!/usr/bin/env bash
# Delete the lab's kind cluster. The Colima VM keeps running; stop it with:
#   colima stop airflow-lab
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/versions.env"
kind delete cluster --name "$KIND_CLUSTER_NAME"
