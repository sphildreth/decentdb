#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "$0")/../../.." && pwd)"
for source in smoke row_view_smoke; do
  cc \
    -I"$root/include" \
    "$root/tests/bindings/c/$source.c" \
    -L"$root/target/debug" \
    -Wl,-rpath,"$root/target/debug" \
    -ldecentdb \
    -o "$root/target/bindings-c-$source"

  "$root/target/bindings-c-$source"
done
