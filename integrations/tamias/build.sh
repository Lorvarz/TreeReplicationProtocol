#!/bin/sh
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
exec docker build --pull=false \
  --file "$repo_root/integrations/tamias/Dockerfile" \
  --tag "${IMAGE_TAG:-treereplication-target:0.1.0}" \
  "$repo_root"
