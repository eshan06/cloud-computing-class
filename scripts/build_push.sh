#!/usr/bin/env bash
# Build every CityFlow image for linux/arm64 (the OKE A1 nodes) and linux/amd64, and push to OCIR (R2).
# Needs Docker Desktop and `docker login ord.ocir.io -u '<namespace>/<username>'` (password = auth token).
#   scripts/build_push.sh             build and push all images with tag v1
#   TAG=v2 scripts/build_push.sh api  build and push one image with another tag
#   PUSH=0 scripts/build_push.sh      build only (fills the build cache)
# Works with the bash 3.2 that ships with macOS.
set -euo pipefail

REG="${REG:-ord.ocir.io/axfjmzzptl5d/4218-team5}"
TAG="${TAG:-v1}"
PUSH="${PUSH:-1}"
cd "$(dirname "$0")/.."

context() {
  case "$1" in
    replayer|processor|api) echo "services/$1" ;;
    mapreduce) echo "jobs/mapreduce" ;;
    *) echo "unknown image: $1" >&2; exit 2 ;;
  esac
}

if [ "$#" -eq 0 ]; then
  set -- replayer processor api mapreduce
fi

docker buildx inspect cityflow >/dev/null 2>&1 || docker buildx create --name cityflow --driver docker-container >/dev/null
for img in "$@"; do
  ctx="$(context "$img")"
  echo "== $img -> $REG/$img:$TAG"
  if [ "$PUSH" = 1 ]; then
    docker buildx build --builder cityflow --platform linux/arm64,linux/amd64 -t "$REG/$img:$TAG" --push "$ctx"
  else
    docker buildx build --builder cityflow --platform linux/arm64,linux/amd64 -t "$REG/$img:$TAG" "$ctx"
  fi
done
