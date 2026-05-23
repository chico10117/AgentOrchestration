#!/usr/bin/env python3
"""Fail CI when runtime images contain package manager cache state."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Iterable


BLOCKED_CACHE_PATHS = (
    "/var/lib/apt/lists",
    "/var/cache/apt",
    "/root/.cache",
    "/root/.cache/pip",
    "/home/appuser/.cache",
    "/home/appuser/.cache/pip",
    "/usr/local/share/.cache",
    "/usr/local/lib/node_modules/npm/.npm",
)


def inspect_rootfs(
    root: Path,
    blocked_paths: Iterable[str] = BLOCKED_CACHE_PATHS,
) -> list[dict]:
    hits = []
    for blocked_path in blocked_paths:
        candidate = root / blocked_path.lstrip("/")
        if not candidate.exists():
            continue
        hits.append(
            {
                "path": blocked_path,
                "kind": "directory" if candidate.is_dir() else "file",
                "sample": _sample(candidate),
            }
        )
    return hits


def inspect_image(image: str) -> list[dict]:
    probe = f"""
import json
from pathlib import Path

blocked_paths = {json.dumps(BLOCKED_CACHE_PATHS)}
hits = []
for blocked_path in blocked_paths:
    candidate = Path(blocked_path)
    if not candidate.exists():
        continue
    if candidate.is_dir():
        sample = [str(item) for item in candidate.rglob("*")][:20]
        kind = "directory"
    else:
        sample = [str(candidate)]
        kind = "file"
    hits.append({{"path": blocked_path, "kind": kind, "sample": sample}})

print(json.dumps(hits))
raise SystemExit(1 if hits else 0)
"""
    result = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--user",
            "0:0",
            "--entrypoint",
            "python",
            image,
            "-c",
            probe,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.stdout.strip():
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError as error:
            raise RuntimeError(result.stdout) from error
    if result.returncode != 0:
        message = result.stderr.strip()
        raise RuntimeError(
            message or f"docker inspection failed with {result.returncode}"
        )
    return []


def image_size_bytes(image: str) -> int | None:
    result = subprocess.run(
        ["docker", "image", "inspect", image, "--format", "{{.Size}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        return None
    try:
        return int(result.stdout.strip())
    except ValueError:
        return None


def _sample(path: Path) -> list[str]:
    if not path.is_dir():
        return [str(path)]
    return [str(item) for item in path.rglob("*")][:20]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "image",
        nargs="?",
        help="Runtime Docker image tag to inspect",
    )
    parser.add_argument(
        "--rootfs",
        type=Path,
        help="Inspect an unpacked rootfs instead of Docker",
    )
    args = parser.parse_args()

    if args.rootfs:
        hits = inspect_rootfs(args.rootfs)
        size = None
    else:
        if not args.image:
            parser.error("image is required unless --rootfs is used")
        hits = inspect_image(args.image)
        size = image_size_bytes(args.image)

    if hits:
        print(
            json.dumps({"ok": False, "blockedCachePaths": hits}, indent=2),
            file=sys.stderr,
        )
        return 1

    summary = {"ok": True, "blockedCachePaths": [], "imageSizeBytes": size}
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
