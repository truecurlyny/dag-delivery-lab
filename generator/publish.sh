#!/usr/bin/env bash
# Generate DAGs and push them to the lab's Gitea as lab/airflow-dags (branch main).
#
#   generator/publish.sh --count 100 [--seed N] [--split-teams]
#
# --split-teams also pushes each team's folder to its own repository,
# lab/team-NN-dags (test 4 variant, mode gitdagbundle-10repo). The files and
# their paths (teams/team-NN/dags/...) are the same as in lab/airflow-dags.
#
# The working copy lives in $LAB_WORK_DIR/airflow-dags (default
# ~/.dag-delivery-lab). Keep it outside synced folders such as iCloud
# Desktop/Documents: sync makes conflict copies and blocks reads.
# Re-running with another --count replaces the generated files in one commit.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
source "$ROOT/platform/versions.env"
source "$ROOT/platform/.env"

COUNT=100
SEED_ARGS=()
SPLIT=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --count) COUNT="$2"; shift 2 ;;
    --seed) SEED_ARGS=(--seed "$2"); shift 2 ;;
    --split-teams) SPLIT=1; shift ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done

WORK="${LAB_WORK_DIR:-$HOME/.dag-delivery-lab}"
REPO_DIR="$WORK/airflow-dags"
REMOTE="http://$GITEA_USER:$GITEA_PASSWORD@127.0.0.1:$GITEA_HOST_PORT/$GITEA_USER/airflow-dags.git"

mkdir -p "$REPO_DIR"
if [[ ! -d "$REPO_DIR/.git" ]]; then
  git -C "$REPO_DIR" init -q -b main
  git -C "$REPO_DIR" config user.name "lab"
  git -C "$REPO_DIR" config user.email "lab@example.invalid"
fi
git -C "$REPO_DIR" remote remove origin 2>/dev/null || true
git -C "$REPO_DIR" remote add origin "$REMOTE"

python3 "$HERE/generate.py" --count "$COUNT" ${SEED_ARGS[@]+"${SEED_ARGS[@]}"} --out "$REPO_DIR"

git -C "$REPO_DIR" add -A
if git -C "$REPO_DIR" diff --cached --quiet; then
  echo "no changes to commit"
else
  git -C "$REPO_DIR" commit -q -m "generate $COUNT DAGs"
fi
git -C "$REPO_DIR" push -q -u origin main --force
echo "pushed $(git -C "$REPO_DIR" rev-parse --short HEAD) to $GITEA_USER/airflow-dags"

[[ $SPLIT == 1 ]] || exit 0
# ---- one repository per team (test 4 variant) ------------------------------
for team_dir in "$REPO_DIR"/teams/team-*; do
  team="$(basename "$team_dir")"
  dir="$WORK/team-repos/$team"
  mkdir -p "$dir"
  if [[ ! -d "$dir/.git" ]]; then
    git -C "$dir" init -q -b main
    git -C "$dir" config user.name "lab"
    git -C "$dir" config user.email "lab@example.invalid"
  fi
  remote="http://$GITEA_USER:$GITEA_PASSWORD@127.0.0.1:$GITEA_HOST_PORT/$GITEA_USER/$team-dags.git"
  git -C "$dir" remote remove origin 2>/dev/null || true
  git -C "$dir" remote add origin "$remote"
  rm -rf "$dir/teams"
  mkdir -p "$dir/teams"
  cp -R "$team_dir" "$dir/teams/"
  git -C "$dir" add -A
  if ! git -C "$dir" diff --cached --quiet; then
    git -C "$dir" commit -q -m "generate $COUNT DAGs ($team)"
  fi
  git -C "$dir" push -q -u origin main --force
  echo "pushed $(git -C "$dir" rev-parse --short HEAD) to $GITEA_USER/$team-dags ($(find "$dir/teams" -name '*.py' | wc -l | tr -d ' ') files)"
done
