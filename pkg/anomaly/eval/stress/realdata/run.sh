#!/usr/bin/env bash
# From the repository root: bash pkg/anomaly/eval/stress/realdata/run.sh
set -euo pipefail
here=pkg/anomaly/eval/stress/realdata
export REALDATA_CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/bruin-anomaly"
mkdir -p "$REALDATA_CACHE/realdata"

while read -r digest file url; do
    path="$REALDATA_CACHE/$file"
    if [[ ! -f $path ]]; then
        curl -fsSL --retry 5 "$url" -o "$path.part"
        printf '%s  %s\n' "$digest" "$path.part" | sha256sum -c -
        mv "$path.part" "$path"
    else
        printf '%s  %s\n' "$digest" "$path" | sha256sum -c -
    fi
done < "$here/sources.txt"

# The benchmark's injection and scoring helpers are package private. Add a
# temporary adapter to eval at compile time, without changing the checkout.
go test -count=1 -timeout=20m -v -overlay="$here/overlay.json" -tags no_duckdb_arrow,realdata "./$here"
