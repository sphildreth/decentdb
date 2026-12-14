#!/usr/bin/env bash
# Backward-compatible entry point. The audited matrix lives in run_matrix.sh.
# Usage: ENGINE=head|v3.0.0 [FULL=0|1] ./scripts/run_benchmarks.sh
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$DIR/run_matrix.sh" "$@"
