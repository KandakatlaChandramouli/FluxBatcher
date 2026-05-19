#!/usr/bin/env bash

set -e

configs=(
  "4 8 1"
  "8 32 4"
  "16 32 4"
)

for cfg in "${configs[@]}"; do
  read -r w b t <<< "$cfg"

  echo "=================================="
  echo "workers=$w batch=$b timeout=$t"
  echo "=================================="

  go run ./cmd/sweep \
    -workers="$w" \
    -batch="$b" \
    -timeout="$t"
done
