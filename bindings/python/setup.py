"""Build the optional ``_fastdecode`` C accelerator.

The wheel build copies the platform native engine into
``decentdb/_native/`` before running setuptools.  ``_fastdecode`` resolves the
engine's ``ddb_*`` symbols through the ``RTLD_GLOBAL`` preload performed by
``decentdb.native.preload_library_for_extensions`` on POSIX.  Windows PE
imports are static, so the extension is linked against the bundled import
library there.

The extension is optional: an sdist install without a native library must
still succeed and fall back to the pure-ctypes driver.
"""

from __future__ import annotations

import sys
from pathlib import Path

from setuptools import Extension, setup

ROOT = Path(__file__).resolve().parent
INCLUDE_DIR = ROOT.parents[1] / "include"
NATIVE_DIR = ROOT / "decentdb" / "_native"


def _fastdecode_extension() -> Extension:
    extension = Extension(
        "decentdb._fastdecode",
        # setuptools requires relative, /-separated source paths.
        sources=["decentdb/_fastdecode.c"],
        include_dirs=[str(INCLUDE_DIR), str(NATIVE_DIR)],
        optional=True,
    )
    if sys.platform == "win32":
        # rustc/MSVC emits the import library as ``<name>.dll.lib``; the plain
        # ``<name>.lib`` is the staticlib and must not be linked into the
        # extension.
        import_library = NATIVE_DIR / "decentdb.dll.lib"
        extension.library_dirs = [str(NATIVE_DIR)]
        if import_library.is_file():
            extension.extra_objects = [str(import_library)]
        else:
            extension.libraries = ["decentdb"]
    return extension


setup(ext_modules=[_fastdecode_extension()])
