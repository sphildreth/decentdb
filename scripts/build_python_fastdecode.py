#!/usr/bin/env python3
"""Build the optional decoder for the active Python ABI and host compiler."""

from pathlib import Path
import sys

from setuptools import Distribution, Extension
from setuptools.command.build_ext import build_ext


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    package = root / "bindings" / "python" / "decentdb"
    windows = sys.platform == "win32"
    extension = Extension(
        "_fastdecode",
        sources=[str(package / "_fastdecode.c")],
        include_dirs=[str(root / "include")],
        # Link the DLL import library, not the staticlib. Linking the
        # staticlib gives the extension a private engine copy, so its
        # ddb_last_error_message thread-local diverges from the DLL loaded by
        # decentdb.native and error messages come back empty.
        extra_objects=(
            [str(root / "target" / "release" / "decentdb.dll.lib")]
            if windows
            else []
        ),
        libraries=(
            ["ws2_32", "synchronization", "ntdll", "advapi32", "userenv",
             "bcrypt", "ole32", "shell32"]
            if windows
            else []
        ),
        library_dirs=[str(root / "target" / "release")] if windows else [],
    )
    distribution = Distribution({"name": "decentdb-fastdecode", "ext_modules": [extension]})
    command = build_ext(distribution)
    command.build_lib = str(package)
    command.build_temp = str(root / ".tmp" / "python-fastdecode" / sys.implementation.cache_tag)
    command.force = True
    command.ensure_finalized()
    command.run()


if __name__ == "__main__":
    main()
