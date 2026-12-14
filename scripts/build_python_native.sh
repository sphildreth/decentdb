#!/usr/bin/env bash
#
# build_python_native.sh — build the engine shared library for a Python wheel.
#
# Copies the platform library into bindings/python/decentdb/_native/ so the
# wheel build (cibuildwheel/setuptools) can bundle it. On Windows the import
# library is copied too because the _fastdecode extension links against it.
#
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

TARGET_DIR="${CARGO_TARGET_DIR:-target}"
NATIVE_DIR="$REPO_ROOT/bindings/python/decentdb/_native"

echo "Building decentdb native library..."
cargo build --locked -p decentdb --release

mkdir -p "$NATIVE_DIR"

case "$(uname -s)" in
  Linux*)
    cp -v "$TARGET_DIR/release/libdecentdb.so" "$NATIVE_DIR/libdecentdb.so"
    ;;
  Darwin*)
    cp -v "$TARGET_DIR/release/libdecentdb.dylib" "$NATIVE_DIR/libdecentdb.dylib"
    ;;
  MINGW*|MSYS*|CYGWIN*)
    cp -v "$TARGET_DIR/release/decentdb.dll" "$NATIVE_DIR/decentdb.dll"
    if [[ -f "$TARGET_DIR/release/decentdb.dll.lib" ]]; then
      cp -v "$TARGET_DIR/release/decentdb.dll.lib" "$NATIVE_DIR/decentdb.dll.lib"
    fi
    ;;
  *)
    echo "Unsupported platform for Python wheel native library: $(uname -s)" >&2
    exit 1
    ;;
esac

echo "Staged native library in $NATIVE_DIR"
