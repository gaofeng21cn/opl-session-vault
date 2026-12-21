from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
import errno
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
from contextlib import closing, contextmanager
from typing import Iterable
import uuid

from .archive_model import ArchiveFileRecord, ArchiveSource
from .config import ArchiveSourceConfig, VaultConfig


_ARCHIVE_CLIENTS = {
    "codex_home": "codex",
    "project_root": "codex",
    "antigravity_root": "antigravity",
    "claude_code": "claude",
    "openclaw_root": "openclaw",
    "file_tree": "files",
    "sqlite_tree": "files",
}
_SQLITE_TREE_SIDECAR_SUFFIXES = ("-wal", "-shm", "-journal")
_SQLITE_TREE_EXCLUDED_NAMES = frozenset({".DS_Store"})
_SQLITE_SUFFIXES = (".db-wal", ".db-shm", ".db")
_ANTIGRAVITY_CONVERSATION_SUFFIXES = (*_SQLITE_SUFFIXES, ".pb")
_JSONL_EDGE_BYTES = 64 * 1024
_ANTIGRAVITY_STATIC_LINK_AGE_SECONDS = 86400
_OPENCLAW_EXCLUDED_TOP_DIRS = frozenset(
    {"tools", "deployment", "tmp", "models", "browser", "npm", "cache", "locks", "logs"}
)
_OPENCLAW_EXCLUDED_NESTED_DIRS = frozenset(
    {"node_modules", ".tmp", "tmp", "thread-writer-locks", "__pycache__", ".venv", ".git"}
)
_OPENCLAW_EXCLUDED_FILE_NAMES = frozenset({".DS_Store"})
_OPENCLAW_SQLITE_SUFFIXES = (".sqlite", ".sqlite3", ".db", ".db3")
_OPENCLAW_SQLITE_SIDECAR_SUFFIXES = (
    ".sqlite-wal",
    ".sqlite-shm",
    ".sqlite-journal",
    ".sqlite3-wal",
    ".sqlite3-shm",
    ".sqlite3-journal",
    ".db-wal",
    ".db-shm",
    ".db-journal",
    ".db3-wal",
    ".db3-shm",
    ".db3-journal",
)
_OPENCLAW_VOLATILE_FILE_SUFFIXES = (
    ".lock",
    ".pid",
    ".sock",
    ".socket",
    ".ipc",
    ".generation-lock.sqlite",
    ".generation-writer.sqlite",
    ".reindex-lock.sqlite",
    ".sqlite.seal",
)
_SQLITE_MAGIC = b"SQLite format 3\x00"


@dataclass(frozen=True)
class ScannedFile:
    source_path: Path
    record: ArchiveFileRecord


@dataclass(frozen=True)
class ScannedSource:
    source: ArchiveSource
    files: tuple[ScannedFile, ...]
    warnings: tuple[str, ...] = ()
    capture_root: Path | None = None
    cold_age_days: int | None = None


@dataclass(frozen=True)
class ArchiveScanResult:
    machine_id: str
    sources: tuple[ScannedSource, ...]
    missing_sources: tuple[str, ...] = ()

    @property
    def files(self) -> tuple[ScannedFile, ...]:
        return tuple(item for source in self.sources for item in source.files)


def machine_id_path(config: VaultConfig) -> Path:
    return config.archive.machine_id_path.expanduser()


def load_or_create_machine_id(config: VaultConfig) -> str:
    path = machine_id_path(config)
    if path.is_file():
        value = path.read_text(encoding="utf-8").strip()
        if value:
            return value
    value = f"machine-{uuid.uuid4().hex}"
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    temporary.write_text(value + "\n", encoding="utf-8")
    temporary.replace(path)
    return value


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _open_text(path: Path):
    if path.name.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8", errors="replace")
    if path.name.endswith(".zst"):
        return _open_zstd_text(path)
    return path.open("r", encoding="utf-8", errors="replace")


@contextmanager
def _open_zstd_text(path: Path):
    zstd = shutil.which("zstd")
    if zstd is None:
        raise OSError("zstd executable is unavailable")
    process = subprocess.Popen(
        [zstd, "--quiet", "--stdout", "--decompress", "--", str(path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdout is not None
        yield process.stdout
        process.stdout.close()
        try:
            returncode = process.wait(timeout=30)
        except subprocess.TimeoutExpired as exc:
            process.kill()
            process.wait()
            raise OSError("zstd decompression timed out") from exc
        stderr = process.stderr.read() if process.stderr is not None else ""
        if returncode != 0:
            raise OSError(stderr.strip() or f"zstd exited with {returncode}")
    finally:
        if process.stdout is not None and not process.stdout.closed:
            process.stdout.close()
        if process.stderr is not None and not process.stderr.closed:
            process.stderr.close()
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def _timestamp(value: object) -> str | None:
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(float(value), UTC).isoformat()
        except (OverflowError, OSError, ValueError):
            return None
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if re.fullmatch(r"\d+(?:\.\d+)?", text):
        return _timestamp(float(text))
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC).isoformat()


def _record_metadata(path: Path) -> tuple[str | None, str | None, str | None, str]:
    session_id: str | None = None
    timestamps: list[str] = []
    parse_status = "parsed"
    try:
        with _open_text(path) as handle:
            for raw in handle:
                try:
                    value = json.loads(raw)
                except json.JSONDecodeError:
                    parse_status = "opaque"
                    continue
                if not isinstance(value, dict):
                    continue
                obj_type = value.get("type")
                payload = value.get("payload")
                if obj_type == "session_meta" and isinstance(payload, dict):
                    candidate = payload.get("id")
                    if isinstance(candidate, str) and candidate:
                        session_id = candidate
                for key in ("timestamp", "time", "created_at"):
                    candidate = _timestamp(value.get(key))
                    if candidate:
                        timestamps.append(candidate)
                if isinstance(payload, dict):
                    for key in ("timestamp", "time", "created_at"):
                        candidate = _timestamp(payload.get(key))
                        if candidate:
                            timestamps.append(candidate)
    except (OSError, UnicodeError):
        return None, None, None, "opaque"
    if not timestamps:
        return session_id, None, None, parse_status
    return session_id, min(timestamps), max(timestamps), parse_status


def _slug(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "-", value).strip("-") or "root"


def _relative_root(config: VaultConfig, path: Path, item: ArchiveSourceConfig) -> str:
    home = config.paths.home.expanduser().resolve()
    workspace = config.paths.workspace_root.expanduser().resolve()
    resolved = path.resolve()
    client = _ARCHIVE_CLIENTS[item.kind]
    if client == "openclaw":
        base = home / ".openclaw"
        if resolved == base or resolved.is_relative_to(base):
            return resolved.relative_to(home).as_posix()
        return Path("openclaw", item.label or resolved.name).as_posix()
    if client in {"antigravity", "claude"}:
        base = home / (".gemini" if client == "antigravity" else ".claude")
        if resolved.is_relative_to(base):
            return resolved.relative_to(home).as_posix()
        return Path(client, item.label or resolved.name).as_posix()
    if item.kind == "sqlite_tree":
        return Path("files", _slug(item.label or resolved.name)).as_posix()
    if resolved == home / ".codex":
        return ".codex"
    try:
        relative = resolved.relative_to(workspace)
    except ValueError:
        relative = Path(item.label or resolved.name)
    return Path("workspace").joinpath(relative).as_posix()


def _source_id(machine_id: str, relative_root: str, item: ArchiveSourceConfig) -> str:
    client = _ARCHIVE_CLIENTS[item.kind]
    identity = f"{machine_id}\0{client}\0{item.kind}\0{relative_root}".encode("utf-8")
    return f"source-{hashlib.sha256(identity).hexdigest()[:24]}"


def _default_source_configs(config: VaultConfig) -> tuple[ArchiveSourceConfig, ...]:
    configured = config.archive.source_paths
    if configured:
        return configured
    values = [ArchiveSourceConfig(path="~/.codex", kind="codex_home", label="home")]
    workspace = config.paths.workspace_root.expanduser()
    if workspace.is_dir():
        for child in sorted(workspace.iterdir(), key=str):
            candidate = child / ".codex"
            if candidate.is_dir():
                values.append(ArchiveSourceConfig(path=str(candidate), kind="project_root", label=child.name))
    return tuple(values)


def _resolve_source_path(config: VaultConfig, raw: str) -> Path:
    path = Path(raw).expanduser()
    if not path.is_absolute():
        path = config.paths.home.expanduser() / path
    return path.resolve()


def _iter_allowed_files(root: Path) -> Iterable[Path]:
    for bucket in ("sessions", "archived_sessions"):
        bucket_root = root / bucket
        if not bucket_root.is_dir():
            continue
        for path in sorted(bucket_root.rglob("*"), key=str):
            if path.is_symlink() or not path.is_file():
                continue
            if path.name.endswith((".jsonl", ".jsonl.gz", ".jsonl.zst")):
                yield path
    index_path = root / "session_index.jsonl"
    if index_path.is_file() and not index_path.is_symlink():
        yield index_path


def _antigravity_session_id(root: Path, path: Path) -> str | None:
    parts = path.relative_to(root).parts
    if parts[0] == "brain" and (len(parts) >= 3 or (len(parts) == 2 and path.is_symlink())):
        return parts[1]
    if parts[0] == "conversations" and len(parts) == 2:
        for suffix in _ANTIGRAVITY_CONVERSATION_SUFFIXES:
            if path.name.endswith(suffix):
                session_id = path.name.removesuffix(suffix)
                return session_id if session_id not in {"", ".", ".."} else None
    return None


def _iter_antigravity_files(root: Path, *, include_nonregular: bool = False) -> Iterable[Path]:
    conversations = root / "conversations"
    if not conversations.is_symlink() and conversations.is_dir():
        for path in sorted(conversations.iterdir()):
            if path.name.endswith(_ANTIGRAVITY_CONVERSATION_SUFFIXES) and (
                include_nonregular or (not path.is_symlink() and path.is_file())
            ):
                yield path

    brain = root / "brain"
    if brain.is_symlink():
        return

    def walk_error(exc: OSError) -> None:
        if include_nonregular and not isinstance(exc, FileNotFoundError):
            raise exc

    for directory, subdirs, filenames in os.walk(brain, onerror=walk_error):
        parent = Path(directory)
        for name in sorted(subdirs):
            child = parent / name
            if parent == brain and name == "tempmediaStorage":
                subdirs.remove(name)
            elif child.is_symlink():
                if include_nonregular:
                    yield child
                subdirs.remove(name)
        subdirs.sort()
        for name in sorted(filenames):
            if parent == brain and name == "tempmediaStorage":
                continue
            path = parent / name
            if include_nonregular or (not path.is_symlink() and path.is_file()):
                yield path


def _iter_claude_code_files(root: Path) -> Iterable[Path]:
    return (path for path in sorted(root.rglob("*.jsonl")) if not path.is_symlink() and path.is_file())


def _is_openclaw_sqlite(path: Path) -> bool:
    low = path.name.lower()
    return not low.endswith(_OPENCLAW_VOLATILE_FILE_SUFFIXES) and low.endswith(_OPENCLAW_SQLITE_SUFFIXES)


def _verify_sqlite_file(path: Path) -> None:
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30.0)) as conn:
            row = conn.execute("PRAGMA quick_check(1)").fetchone()
    except sqlite3.Error as exc:
        raise ValueError(f"SQLite integrity check failed: {path}: {exc}") from exc
    result = row[0] if row else None
    if result != "ok":
        raise ValueError(f"SQLite integrity check failed: {path}: {result!r}")


def _iter_openclaw_files(root: Path) -> Iterable[Path]:
    def walk_error(exc: OSError) -> None:
        if not isinstance(exc, FileNotFoundError):
            raise exc

    for directory, subdirs, filenames in os.walk(root, onerror=walk_error):
        parent = Path(directory)
        excluded_dirs = (
            _OPENCLAW_EXCLUDED_TOP_DIRS | _OPENCLAW_EXCLUDED_NESTED_DIRS
            if parent == root
            else _OPENCLAW_EXCLUDED_NESTED_DIRS
        )
        kept_subdirs: list[str] = []
        for name in sorted(subdirs):
            if name in excluded_dirs:
                continue
            child = parent / name
            try:
                info = child.lstat()
            except FileNotFoundError:
                continue
            if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
                continue
            kept_subdirs.append(name)
        subdirs[:] = kept_subdirs
        for name in sorted(filenames):
            if name in _OPENCLAW_EXCLUDED_FILE_NAMES:
                continue
            low = name.lower()
            if low.endswith(_OPENCLAW_SQLITE_SIDECAR_SUFFIXES) or low.endswith(_OPENCLAW_VOLATILE_FILE_SUFFIXES):
                continue
            path = parent / name
            try:
                info = path.lstat()
            except FileNotFoundError:
                continue
            if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
                continue
            yield path


def _openclaw_unit_id(root: Path, path: Path) -> str:
    parts = path.relative_to(root).parts
    if len(parts) >= 2 and parts[0] == "agents":
        return f"agent:{parts[1]}"
    if len(parts) == 1:
        return "openclaw:root"
    return f"openclaw:{parts[0]}"


def _openclaw_timestamp(value: object) -> str | None:
    if isinstance(value, (int, float)):
        numeric = float(value)
        seconds = numeric / 1000.0 if abs(numeric) >= 1e11 else numeric
        return _timestamp(seconds)
    if isinstance(value, str):
        text = value.strip()
        if re.fullmatch(r"-?\d+(?:\.\d+)?", text):
            numeric = float(text)
            seconds = numeric / 1000.0 if abs(numeric) >= 1e11 else numeric
            return _timestamp(seconds)
    return _timestamp(value)


def _openclaw_sqlite_times(path: Path) -> tuple[str | None, str | None]:
    if path.name != "openclaw-agent.sqlite" or not path.is_file() or path.stat().st_size == 0:
        return None, None
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5.0)) as conn:
            table = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='transcript_events'"
            ).fetchone()
            if table is None:
                return None, None
            row = conn.execute("SELECT MIN(created_at), MAX(created_at) FROM transcript_events").fetchone()
    except (OSError, sqlite3.Error):
        return None, None
    if row is None:
        return None, None
    return _openclaw_timestamp(row[0]), _openclaw_timestamp(row[1])


def _jsonl_timestamp(line: bytes, keys: tuple[str, ...]) -> str | None:
    try:
        event = json.loads(line)
    except (ValueError, RecursionError):
        return None
    if isinstance(event, dict):
        for key in keys:
            timestamp = _timestamp(event.get(key))
            if timestamp:
                return timestamp
    return None


def _jsonl_edge_times(path: Path, keys: tuple[str, ...]) -> tuple[str | None, str | None]:
    try:
        with path.open("rb") as handle:
            first = handle.readline(_JSONL_EDGE_BYTES + 1)
            size = handle.seek(0, os.SEEK_END)
            offset = max(0, size - _JSONL_EDGE_BYTES)
            handle.seek(max(0, offset - 1))
            tail = handle.read(_JSONL_EDGE_BYTES + 1)
    except OSError:
        return None, None
    if offset:
        tail = tail[1:] if tail.startswith(b"\n") else tail.partition(b"\n")[2]
    start = _jsonl_timestamp(first, keys) if len(first) <= _JSONL_EDGE_BYTES else None
    end = next(
        (value for line in reversed(tail.split(b"\n")) if (value := _jsonl_timestamp(line, keys))),
        None,
    )
    return start, end


def _antigravity_times(root: Path, session_id: str) -> tuple[str | None, str | None]:
    logs = root / "brain" / session_id / ".system_generated" / "logs"
    if any(parent.is_symlink() for parent in (logs, *logs.parents) if parent.is_relative_to(root)):
        return None, None
    starts, ends = [], []
    for name in ("transcript.jsonl", "transcript_full.jsonl"):
        path = logs / name
        if not path.is_symlink() and path.is_file():
            start, end = _jsonl_edge_times(path, ("created_at",))
            if start:
                starts.append(start)
            if end:
                ends.append(end)
    return min(starts, default=None), max(ends, default=None)


def _relative_file(root: Path, path: Path) -> str:
    return path.relative_to(root).as_posix()


def _capture_file(path: Path, destination: Path) -> bool:
    """Capture a private prefix from one open file, even if Codex moves it."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise ValueError(f"archive capture must be a regular file, not a link: {path}") from exc
        raise
    with os.fdopen(descriptor, "rb") as source:
        before = os.fstat(source.fileno())
        if not stat.S_ISREG(before.st_mode):
            raise ValueError(f"archive source is not a regular file: {path}")
        remaining = before.st_size
        with destination.open("xb") as output:
            while remaining:
                chunk = source.read(min(remaining, 1024 * 1024))
                if not chunk:
                    break
                output.write(chunk)
                remaining -= len(chunk)
        after = os.fstat(source.fileno())
    os.chmod(destination, stat.S_IMODE(before.st_mode))
    os.utime(destination, ns=(before.st_atime_ns, before.st_mtime_ns))
    return bool(remaining) or (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns)


def _capture_antigravity_file(path: Path, destination: Path, static_before: float) -> bool:
    info = path.lstat()
    if stat.S_ISREG(info.st_mode) and not path.name.endswith(_SQLITE_SUFFIXES) and info.st_mtime < static_before:
        destination.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(path, destination, follow_symlinks=False)
        except OSError:
            pass
        else:
            return False
    return _capture_file(path, destination)


def _cleanup_sqlite_artifacts(destination: Path) -> None:
    for suffix in ("", "-wal", "-shm", "-journal"):
        candidate = destination if not suffix else destination.with_name(destination.name + suffix)
        candidate.unlink(missing_ok=True)


def _is_sqlite_file_header(path: Path) -> bool:
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return False
    try:
        with os.fdopen(descriptor, "rb") as source:
            st = os.fstat(source.fileno())
            if not stat.S_ISREG(st.st_mode):
                return False
            return source.read(len(_SQLITE_MAGIC)) == _SQLITE_MAGIC
    except OSError:
        return False


def _iter_sqlite_tree_files(root: Path) -> Iterable[Path]:
    for path in sorted(root.rglob("*"), key=str):
        if path.is_symlink() or not path.is_file():
            continue
        if path.name in _SQLITE_TREE_EXCLUDED_NAMES:
            continue
        skip_sidecar = False
        for suffix in _SQLITE_TREE_SIDECAR_SUFFIXES:
            if path.name.endswith(suffix):
                base = path.with_name(path.name[: -len(suffix)])
                if not base.is_symlink() and base.is_file() and _is_sqlite_file_header(base):
                    skip_sidecar = True
                    break
        if skip_sidecar:
            continue
        yield path


def _capture_sqlite_consistent(path: Path, destination: Path, *, label: str) -> bool:
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise ValueError(f"archive capture must be a regular file, not a link: {path}") from exc
        raise
    with os.fdopen(descriptor, "rb") as source:
        before = os.fstat(source.fileno())
        if not stat.S_ISREG(before.st_mode):
            raise ValueError(f"archive source is not a regular file: {path}")
        header = source.read(len(_SQLITE_MAGIC))

    wal_mtime_ns = 0
    wal_has_data = False
    wal_path = path.with_name(path.name + "-wal")
    try:
        wal_stat = wal_path.lstat()
    except FileNotFoundError:
        pass
    else:
        if stat.S_ISREG(wal_stat.st_mode):
            wal_mtime_ns = wal_stat.st_mtime_ns
            wal_has_data = wal_stat.st_size > 0
    effective_mtime_ns = max(before.st_mtime_ns, wal_mtime_ns)

    if before.st_size == 0 and not wal_has_data:
        destination.parent.mkdir(parents=True, exist_ok=True)
        with destination.open("xb"):
            pass
        os.chmod(destination, stat.S_IMODE(before.st_mode))
        os.utime(destination, ns=(before.st_atime_ns, effective_mtime_ns))
        return False

    if before.st_size > 0 and header != _SQLITE_MAGIC:
        raise ValueError(f"{label} SQLite file has invalid header: {path}")

    lstat_now = path.lstat()
    if stat.S_ISLNK(lstat_now.st_mode) or (lstat_now.st_dev, lstat_now.st_ino) != (before.st_dev, before.st_ino):
        raise ValueError(f"archive source changed during open: {path}")

    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(f"staged SQLite destination already exists: {destination}")
    try:
        source_uri = path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(source_uri, uri=True, timeout=30.0)) as src_conn:
            with closing(sqlite3.connect(destination, timeout=10.0)) as dst_conn:
                src_conn.backup(dst_conn)
                dst_conn.execute("PRAGMA journal_mode=DELETE")
        for suffix in ("-wal", "-shm", "-journal"):
            destination.with_name(destination.name + suffix).unlink(missing_ok=True)
        _verify_sqlite_file(destination)
    except sqlite3.Error as exc:
        _cleanup_sqlite_artifacts(destination)
        raise ValueError(f"{label} SQLite online snapshot failed: {path}: {exc}") from exc
    except Exception:
        _cleanup_sqlite_artifacts(destination)
        raise

    os.chmod(destination, stat.S_IMODE(before.st_mode))
    os.utime(destination, ns=(before.st_atime_ns, effective_mtime_ns))
    return False


def _capture_openclaw_sqlite(path: Path, destination: Path) -> bool:
    return _capture_sqlite_consistent(path, destination, label="OpenClaw")


def _capture_sqlite_tree_file(path: Path, destination: Path) -> bool:
    if _is_sqlite_file_header(path):
        return _capture_sqlite_consistent(path, destination, label="SQLite tree")
    return _capture_file(path, destination)


def _capture_openclaw_file(path: Path, destination: Path, static_before: float) -> bool:
    if _is_openclaw_sqlite(path):
        return _capture_openclaw_sqlite(path, destination)
    info = path.lstat()
    if stat.S_ISREG(info.st_mode) and info.st_mtime < static_before:
        destination.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(path, destination, follow_symlinks=False)
        except OSError:
            pass
        else:
            return False
    return _capture_file(path, destination)


def _scan_source(
    config: VaultConfig,
    machine_id: str,
    item: ArchiveSourceConfig,
    *,
    capture_root: Path | None = None,
) -> ScannedSource | None:
    root = _resolve_source_path(config, item.path)
    if not root.is_dir():
        return None
    relative_root = _relative_root(config, root, item)
    source = ArchiveSource(
        source_id=_source_id(machine_id, relative_root, item),
        machine_id=machine_id,
        client=_ARCHIVE_CLIENTS[item.kind],
        kind=item.kind,
        root_path=str(root),
        relative_root=relative_root,
        label=item.label,
    )
    files: list[ScannedFile] = []
    warnings: list[str] = []
    seen: set[Path] = set()
    captured = capture_root / source.source_id if capture_root is not None and item.kind != "file_tree" else None
    session_times: dict[str, tuple[str | None, str | None]] = {}
    static_before = datetime.now(UTC).timestamp() - _ANTIGRAVITY_STATIC_LINK_AGE_SECONDS
    if item.kind == "antigravity_root":
        candidates = _iter_antigravity_files(root)
    elif item.kind == "claude_code":
        candidates = _iter_claude_code_files(root)
    elif item.kind == "openclaw_root":
        candidates = _iter_openclaw_files(root)
    elif item.kind == "sqlite_tree":
        candidates = _iter_sqlite_tree_files(root)
    elif item.kind == "file_tree":
        candidates = sorted(root.rglob("*"), key=str)
    else:
        candidates = _iter_allowed_files(root)
    for path in candidates:
        if path.is_symlink() or (captured is None and not path.is_file()):
            continue
        resolved = path.resolve()
        if resolved in seen:
            continue
        seen.add(resolved)
        read_path = path
        if captured is not None:
            read_path = captured / _relative_file(root, path)
            try:
                if item.kind == "antigravity_root":
                    capture_changed = _capture_antigravity_file(path, read_path, static_before)
                elif item.kind == "openclaw_root":
                    capture_changed = _capture_openclaw_file(path, read_path, static_before)
                elif item.kind == "sqlite_tree":
                    capture_changed = _capture_sqlite_tree_file(path, read_path)
                else:
                    capture_changed = _capture_file(path, read_path)
            except FileNotFoundError:
                if source.client == "antigravity" or (source.client == "openclaw" and not _is_openclaw_sqlite(path)):
                    warnings.append(f"unstable:{path}")
                    continue
                # Codex archives by renaming sessions/<date>/<name> into this
                # exact bucket. Capture its current bytes; never omit a member.
                if source.client != "codex" or path.relative_to(root).parts[0] != "sessions":
                    raise
                relocated = root / "archived_sessions" / path.name
                capture_changed = _capture_file(relocated, read_path)
                warnings.append(f"relocated-during-capture:{path}")
            if capture_changed:
                warnings.append(f"unstable:{path}")
        try:
            before = read_path.lstat() if source.client in {"antigravity", "openclaw"} else read_path.stat()
            if source.client in {"antigravity", "openclaw"} and not stat.S_ISREG(before.st_mode):
                warnings.append(f"unstable:{path}")
                continue
            digest = _sha256_file(read_path)
            after = read_path.stat()
        except FileNotFoundError:
            if source.client != "antigravity" and not (source.client == "openclaw" and not _is_openclaw_sqlite(path)):
                raise
            warnings.append(f"unstable:{path}")
            continue
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            warnings.append(f"unstable:{path}")
        relative = Path(relative_root) / _relative_file(root, path)
        time_source = "none"
        if item.kind == "file_tree":
            session_id = f"file-{hashlib.sha256(relative.as_posix().encode('utf-8')).hexdigest()[:24]}"
            start_at, end_at, parse_status = None, None, "opaque"
        elif item.kind == "sqlite_tree":
            session_id = f"file-{hashlib.sha256(relative.as_posix().encode('utf-8')).hexdigest()[:24]}"
            is_sqlite = _is_sqlite_file_header(read_path)
            mtime = datetime.fromtimestamp(after.st_mtime, UTC).isoformat()
            time_source = "filesystem_mtime"
            start_at, end_at = mtime, mtime
            parse_status = "sqlite" if is_sqlite else "opaque"
        elif source.client == "openclaw":
            session_id = _openclaw_unit_id(root, path)
            is_sqlite = _is_openclaw_sqlite(path)
            mtime = datetime.fromtimestamp(after.st_mtime, UTC).isoformat()
            start_at, end_at = (
                _openclaw_sqlite_times(read_path)
                if is_sqlite and captured is not None and path.name == "openclaw-agent.sqlite"
                else (None, None)
            )
            time_source = "sqlite_event" if start_at and end_at else "filesystem_mtime"
            start_at, end_at = start_at or mtime, end_at or mtime
            start_at, end_at = min(start_at, end_at), max(start_at, end_at)
            parse_status = "sqlite" if is_sqlite else "opaque"
        elif source.client in {"antigravity", "claude"}:
            if source.client == "antigravity":
                session_id = _antigravity_session_id(root, path)
                if session_id is not None and session_id not in session_times:
                    session_times[session_id] = _antigravity_times(root, session_id)
                start_at, end_at = session_times.get(session_id, (None, None))
                parse_status = "antigravity" if start_at or end_at else "opaque"
                if session_id is None:
                    session_id = f"file-{hashlib.sha256(relative.as_posix().encode('utf-8')).hexdigest()[:24]}"
            else:
                session_id = path.stem
                start_at, end_at = _jsonl_edge_times(read_path, ("timestamp", "created_at"))
                parse_status = "parsed" if start_at or end_at else "opaque"
            mtime = datetime.fromtimestamp(after.st_mtime, UTC).isoformat()
            time_source = "session_event" if start_at and end_at else "filesystem_mtime"
            start_at, end_at = start_at or mtime, end_at or mtime
            start_at, end_at = min(start_at, end_at), max(start_at, end_at)
        elif path.name == "session_index.jsonl":
            session_id, start_at, end_at, parse_status = "index", None, None, "index"
        else:
            session_id, start_at, end_at, parse_status = _record_metadata(read_path)
            time_source = "session_event" if start_at else "none"
            if not session_id:
                session_id = f"codex-{hashlib.sha256(relative.as_posix().encode('utf-8')).hexdigest()[:24]}"
        files.append(
            ScannedFile(
                source_path=path,
                record=ArchiveFileRecord(
                    path=relative.as_posix(),
                    session_id=session_id,
                    bytes=after.st_size,
                    sha256=digest,
                    start_at=start_at,
                    end_at=end_at,
                    time_source=time_source,
                    parse_status=parse_status,
                    member=_relative_file(root, path),
                ),
            )
        )
    return ScannedSource(
        source=source,
        files=tuple(files),
        warnings=tuple(sorted(set(warnings))),
        capture_root=captured,
        cold_age_days=item.cold_age_days,
    )


def scan_codex_sources(
    config: VaultConfig,
    *,
    machine_id: str | None = None,
    source_configs: tuple[ArchiveSourceConfig, ...] | None = None,
    capture_root: Path | None = None,
) -> ArchiveScanResult:
    resolved_machine_id = machine_id or load_or_create_machine_id(config)
    sources: list[ScannedSource] = []
    missing: list[str] = []
    for item in source_configs or _default_source_configs(config):
        scanned = _scan_source(config, resolved_machine_id, item, capture_root=capture_root)
        if scanned is None:
            missing.append(item.path)
            continue
        sources.append(scanned)
    return ArchiveScanResult(
        machine_id=resolved_machine_id,
        sources=tuple(sorted(sources, key=lambda item: item.source.source_id)),
        missing_sources=tuple(sorted(missing)),
    )


scan_archive_sources = scan_codex_sources
