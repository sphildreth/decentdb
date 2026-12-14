"""Single source for the installed Python package version.

The version is read from the installed distribution metadata so
``pyproject.toml`` remains the only place it is maintained.
"""

from __future__ import annotations

try:
    from importlib.metadata import PackageNotFoundError, version

    __version__ = version("decentdb")
except PackageNotFoundError:  # pragma: no cover - source tree without metadata
    __version__ = "0.0.0+unknown"
