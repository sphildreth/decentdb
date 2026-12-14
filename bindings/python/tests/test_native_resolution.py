"""Tests for native library resolution and ABI compatibility checks."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from decentdb import native


class _FakeLibrary:
    def __init__(self, abi_version: int, engine_version: bytes = b"3.0.0") -> None:
        self._abi_version = abi_version
        self._engine_version = engine_version

    def ddb_abi_version(self) -> int:
        return self._abi_version

    def ddb_version(self) -> bytes:
        return self._engine_version


class _AncientLibrary:
    pass


def test_env_override_takes_precedence(monkeypatch, tmp_path):
    override = tmp_path / "custom-libdecentdb.so"
    monkeypatch.setenv("DECENTDB_NATIVE_LIB", str(override))

    candidates = native._candidate_library_paths(
        package_dir=tmp_path / "decentdb", cwd=tmp_path
    )

    assert candidates == [str(override)]


def test_bundled_native_library_is_first_candidate(monkeypatch, tmp_path):
    monkeypatch.delenv("DECENTDB_NATIVE_LIB", raising=False)
    package_dir = tmp_path / "decentdb"

    candidates = native._candidate_library_paths(
        package_dir=package_dir, cwd=tmp_path / "workdir"
    )

    assert candidates[0] == str(package_dir / "_native" / "libdecentdb.so")
    assert candidates[1] == str(package_dir / "_native" / "libdecentdb.dylib")
    assert candidates[2] == str(package_dir / "_native" / "decentdb.dll")


def test_source_checkout_target_is_still_searched(monkeypatch, tmp_path):
    monkeypatch.delenv("DECENTDB_NATIVE_LIB", raising=False)
    package_dir = tmp_path / "repo" / "bindings" / "python" / "decentdb"

    candidates = native._candidate_library_paths(
        package_dir=package_dir, cwd=tmp_path / "repo"
    )

    assert str(tmp_path / "repo" / "target" / "release" / "libdecentdb.so") in candidates


def test_abi_mismatch_names_both_versions():
    with pytest.raises(RuntimeError) as excinfo:
        native._check_native_compatibility(
            _FakeLibrary(abi_version=6, engine_version=b"3.0.0"),
            "/opt/decentdb/libdecentdb.so",
        )

    message = str(excinfo.value)
    assert "requires C ABI 7" in message
    assert "reports ABI 6" in message
    assert "decentdb 3.0.0" in message
    assert "/opt/decentdb/libdecentdb.so" in message


def test_ancient_library_produces_actionable_error():
    with pytest.raises(RuntimeError, match="too old"):
        native._check_native_compatibility(
            _AncientLibrary(), "/opt/decentdb/libdecentdb.so"
        )


def test_resolution_error_mentions_wheel_and_override(monkeypatch):
    monkeypatch.setattr(native, "_candidate_library_paths", lambda: [])

    with pytest.raises(RuntimeError) as excinfo:
        native.resolve_library_path()

    message = str(excinfo.value)
    assert "decentdb` wheel" in message
    assert "DECENTDB_NATIVE_LIB" in message


def test_expected_abi_matches_header():
    header = Path(__file__).resolve().parents[3] / "include" / "decentdb.h"
    if not header.is_file():
        pytest.skip("running outside a repository checkout")

    match = re.search(
        r"^#define\s+DDB_ABI_VERSION\s+(\d+)u?",
        header.read_text(encoding="utf-8"),
        flags=re.MULTILINE,
    )
    assert match is not None, f"no DDB_ABI_VERSION in {header}"
    assert int(match.group(1)) == native.EXPECTED_ABI_VERSION
