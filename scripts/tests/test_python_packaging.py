"""Guard the PyPI packaging contract that the release workflow depends on."""

from __future__ import annotations

import tomllib
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PYPROJECT = ROOT / "bindings" / "python" / "pyproject.toml"
SETUP_PY = ROOT / "bindings" / "python" / "setup.py"
VERSION_FILE = ROOT / "VERSION"


class PythonPackagingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.document = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))
        cls.project = cls.document["project"]

    def test_core_install_is_dependency_free(self) -> None:
        self.assertEqual(self.project["dependencies"], [])

    def test_optional_integrations_live_in_extras(self) -> None:
        extras = self.project["optional-dependencies"]
        self.assertIn("sqlalchemy", extras)
        self.assertIn("tools", extras)
        self.assertIn("numpy", extras)
        self.assertIn("all", extras)
        self.assertIn("test", extras)
        self.assertTrue(any("SQLAlchemy" in item for item in extras["sqlalchemy"]))
        self.assertTrue(any("rich" in item for item in extras["tools"]))
        self.assertTrue(any("numpy" in item for item in extras["numpy"]))

    def test_test_extra_keeps_the_existing_suite_installable(self) -> None:
        test_extra = " ".join(self.project["optional-dependencies"]["test"])
        for dependency in ("pytest", "psutil", "SQLAlchemy", "rich", "numpy"):
            self.assertIn(dependency, test_extra)

    def test_wheels_bundle_native_library_and_typing_marker(self) -> None:
        package_data = self.document["tool"]["setuptools"]["package-data"]["decentdb"]
        self.assertIn("_native/*", package_data)
        self.assertIn("py.typed", package_data)

    def test_native_import_library_is_not_packaged(self) -> None:
        excluded = self.document["tool"]["setuptools"]["exclude-package-data"][
            "decentdb"
        ]
        self.assertIn("_native/*.lib", excluded)
        self.assertIn("*.c", excluded)
        self.assertIn("*.h", excluded)

    def test_python_version_tracks_canonical_version(self) -> None:
        self.assertEqual(
            self.project["version"],
            VERSION_FILE.read_text(encoding="utf-8").strip(),
        )

    def test_setup_py_builds_optional_fastdecode_extension(self) -> None:
        self.assertTrue(SETUP_PY.is_file())
        setup_py = SETUP_PY.read_text(encoding="utf-8")
        self.assertIn("decentdb._fastdecode", setup_py)
        self.assertIn("optional=True", setup_py)
        self.assertIn("decentdb.dll.lib", setup_py)


if __name__ == "__main__":
    unittest.main()
