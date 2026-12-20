"""Optional zero-regression native Rust acceleration bridge (`asv-core`)."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import subprocess
from typing import Any

_ORIG_OS_OPEN = os.open
_ORIG_OS_SCANDIR = os.scandir
_ORIG_PATH_LSTAT = Path.lstat


def find_asv_core_bin() -> str | None:
    """Locate the compiled `asv-core` native Rust binary if present and enabled."""
    disabled = os.environ.get("ASV_DISABLE_NATIVE", "").strip().lower()
    if disabled in {"1", "true", "yes", "on"}:
        return None

    explicit = os.environ.get("ASV_CORE_BIN", "").strip()
    if explicit and os.path.isfile(explicit) and os.access(explicit, os.X_OK):
        return explicit

    repo_root = Path(__file__).resolve().parents[2]
    candidates = [
        repo_root / "native" / "asv-core" / "target" / "release" / "asv-core",
        Path.home() / ".local" / "bin" / "asv-core",
    ]
    for cand in candidates:
        if cand.is_file() and os.access(cand, os.X_OK):
            return str(cand)

    return shutil.which("asv-core")


def native_fs_hooks_unpatched() -> bool:
    """Skip native binary when unit tests monkeypatch Python filesystem syscalls."""
    return (
        os.open is _ORIG_OS_OPEN
        and os.scandir is _ORIG_OS_SCANDIR
        and Path.lstat is _ORIG_PATH_LSTAT
    )


def native_project_file(source_path: Path, dest_path: Path, *, client: str = "codex") -> dict[str, int] | None:
    binary = find_asv_core_bin()
    if not binary:
        return None
    subcmd = "project-openclaw" if client == "openclaw" else "project-codex"
    proc = subprocess.run(
        [binary, subcmd, str(source_path), str(dest_path)],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    if proc.returncode != 0:
        return None
    try:
        payload = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return None
    return {
        "source_bytes": int(payload["source_bytes"]),
        "dest_bytes": int(payload["dest_bytes"]),
        "token_events": int(payload.get("token_events", 0)),
    }


def native_project_batch(items: list[dict[str, str]]) -> dict[str, dict[str, int]] | None:
    """Project multiple Codex/OpenClaw session files in parallel across all CPU cores."""
    if not items:
        return {}
    binary = find_asv_core_bin()
    if not binary:
        return None
    proc = subprocess.run(
        [binary, "project-batch"],
        input=json.dumps(items),
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    if proc.returncode != 0:
        return None
    try:
        rows = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return None
    if not isinstance(rows, list) or len(rows) != len(items):
        return None
    out: dict[str, dict[str, int]] = {}
    for row in rows:
        out[str(row["dest"])] = {
            "source_bytes": int(row["source_bytes"]),
            "dest_bytes": int(row["dest_bytes"]),
            "token_events": int(row.get("token_events", 0)),
        }
    return out


def native_collect_cold(root: Path, source: Path, *, hashes: bool) -> dict[str, Any] | None:
    """Run parallel O_NOFOLLOW cold-archive directory collection via `asv-core`."""
    if not native_fs_hooks_unpatched():
        return None
    binary = find_asv_core_bin()
    if not binary:
        return None
    argv = [binary, "collect-cold", "--root", str(root), "--source", str(source)]
    if hashes:
        argv.append("--hashes")
    proc = subprocess.run(
        argv,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    if proc.returncode != 0:
        err = (proc.stderr or "").strip()
        if any(
            msg in err
            for msg in (
                "cold unit must be strictly inside Codex home",
                "cross-volume batch excluded",
                "worktree or lock/lease material is retained",
                "symlink or special file excluded",
                "symlink excluded",
                "file changed",
            )
        ):
            raise ValueError(err)
        return None
    try:
        payload = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return None
    return payload if isinstance(payload, dict) else None
