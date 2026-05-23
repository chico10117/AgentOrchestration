"""Regression coverage for runtime image cache inspection."""

from __future__ import annotations

import importlib.util
from pathlib import Path


MODULE_PATH = (
    Path(__file__).resolve().parents[1]
    / "scripts"
    / "inspect_runtime_image.py"
)
SPEC = importlib.util.spec_from_file_location(
    "inspect_runtime_image",
    MODULE_PATH,
)
inspect_runtime_image = importlib.util.module_from_spec(SPEC)
assert SPEC and SPEC.loader
SPEC.loader.exec_module(inspect_runtime_image)


def test_clean_rootfs_passes(tmp_path):
    (tmp_path / "app").mkdir()

    assert inspect_runtime_image.inspect_rootfs(tmp_path) == []


def test_apt_cache_directory_fails(tmp_path):
    apt_lists = tmp_path / "var" / "lib" / "apt" / "lists"
    apt_lists.mkdir(parents=True)
    (apt_lists / "package-index").write_text("cached package metadata")

    hits = inspect_runtime_image.inspect_rootfs(tmp_path)

    assert hits == [
        {
            "path": "/var/lib/apt/lists",
            "kind": "directory",
            "sample": [str(apt_lists / "package-index")],
        }
    ]


def test_pip_cache_directory_fails(tmp_path):
    pip_cache = tmp_path / "root" / ".cache" / "pip"
    pip_cache.mkdir(parents=True)
    (pip_cache / "wheel-cache").write_text("cached wheel")

    hits = inspect_runtime_image.inspect_rootfs(tmp_path)

    assert hits[0]["path"] == "/root/.cache"
    assert str(pip_cache / "wheel-cache") in hits[0]["sample"]
