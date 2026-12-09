#!/usr/bin/env bash
# Smoke-test a packaged native release archive in a clean temp directory.
set -euo pipefail

archive=${1:?usage: release_native_smoke.sh <release-archive>}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

case "$archive" in
  *.tar.gz) tar -xzf "$archive" -C "$work" ;;
  *.zip) unzip -q "$archive" -d "$work" ;;
  *) echo "unsupported archive: $archive" >&2; exit 2 ;;
esac

cli=$(find "$work" -type f -name decentdb -perm -u+x | head -n1)
if [[ -z "$cli" ]]; then
  echo "decentdb CLI not found in $archive" >&2
  exit 1
fi

"$cli" version
"$cli" exec --db "$work/smoke.ddb" --sql \
  "CREATE TABLE smoke(id INT64 PRIMARY KEY, value TEXT); \
   INSERT INTO smoke VALUES (1, 'ok'); \
   SELECT value FROM smoke;"
"$cli" doctor --db "$work/smoke.ddb" --format json >/dev/null
echo "native release smoke passed"
