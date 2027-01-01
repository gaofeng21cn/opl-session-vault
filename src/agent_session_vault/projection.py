from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
import base64
from contextlib import closing, contextmanager
import gzip
import hashlib
import inspect
import io
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess

from . import openclaw
from .antigravity import (
    STALE_SESSION_MIN_AGE_SECONDS,
    _SESSION_ID_RE,
    _SESSION_WARNING_RE,
    _entry_is_stale,
    _is_stale,
    _tree_is_stale,
    _parse_timestamp,
    _sha256,
    _write_json_atomically,
    repair_stale_sessions,
    stale_session_ids,
)
from .openclaw import (
    OPENCLAW_PROJECTION_VERSION, openclaw_projection_files, openclaw_project_record,
    openclaw_decompress, openclaw_is_codex_rollout, openclaw_read_text,
)
from .archive import _sha256_file
from .config import VaultConfig
from .native_accel import (
    native_project_batch,
    native_project_file as _native_project_file,  # noqa: F401
)


PROJECTION_ROOTS_MANIFEST_NAME = "roots-manifest.json"
PROJECTION_INVENTORY_NAME = "inventory.json"
LOCAL_PROJECTION_STATE_NAME = ".projection-state.json"
LOCAL_PROJECTION_ROOTS_MANIFEST_NAME = ".projection-roots-manifest.json"
LOCAL_PROJECTION_INVENTORY_NAME = ".projection-inventory.json"
PROJECTION_METADATA_NAMES = {PROJECTION_ROOTS_MANIFEST_NAME, PROJECTION_INVENTORY_NAME}
LOCAL_HOME_IMPORT_NAME = "local-home"
LOCAL_HOME_STATE_NAME = ".local-home-projection-state.json"
LOCAL_HOME_CLIENTS = (
    "codex",
    "gemini",
    "openclaw",
    "antigravity",
    "antigravity-cli",
    "antigravity-extension",
    "zcode",
    "claude",
    "dsh",
    "grok",
)
HOME_CLIENT_SOURCE_SPECS = (
    ("codex", ".codex"),
    ("gemini", ".gemini"),
    ("openclaw", ".openclaw"),
    ("zcode", ".zcode"),
    ("antigravity-cli", ".gemini/antigravity-cli/conversations"),
    ("antigravity-extension", ".gemini/antigravity/conversations"),
    ("antigravity-extension", ".gemini/antigravity-ide/conversations"),
    ("antigravity-extension", ".gemini/antigravity-insiders/conversations"),
    ("claude", ".claude"),
    ("dsh", ".dsh/sessions"),
    ("grok", ".grok/sessions"),
    ("grok", ".grok/agent-host/sessions"),
)
CODEX_PROJECTION_VERSION = 4
CODEX_USAGE_RECORD_FIELDS = (
    "input_tokens", "output_tokens", "cached_input_tokens", "cache_read_input_tokens",
    "reasoning_output_tokens", "total_tokens", "service_tier",
)
CODEX_SYSTEM_INJECTED_PREFIXES = (
    "<environment_context>",
    "<system-reminder>",
    "<user_instructions>",
)


@dataclass(frozen=True)
class DiscoveredRoot:
    client: str
    root_id: str
    source_path: Path
    label: str | None
    kind: str | None


@dataclass(frozen=True)
class ProjectionBundle:
    machine_name: str
    snapshot_id: str
    bundle_dir: Path
    manifest_path: Path
    bundle_path: Path
    roots_manifest_path: Path
    inventory_path: Path | None
    bundle_bytes: int
    mode: str = "projection_full"
    base_snapshot_id: str | None = None
    fallback_reason: str | None = None
    state_status: str | None = None
    files_seen: int = 0
    files_projected: int = 0
    files_reused: int = 0
    client_statuses: dict[str, str] | None = None


@dataclass(frozen=True)
class LocalHomeProjectionResult:
    machine_root: Path
    projection_home: Path
    state_path: Path
    files_seen: int
    files_written: int
    files_skipped: int
    source_bytes_total: int
    dest_bytes_total: int
    token_events_total: int
    clients: tuple[str, ...]
    client_statuses: dict[str, str]
    dry_run: bool


@dataclass(frozen=True)
class _LocalProjectionFile:
    client: str
    source_path: Path
    relative_destination: Path


def _json_load(line: str) -> dict | None:
    try:
        value = json.loads(line)
    except Exception:
        return None
    return value if isinstance(value, dict) else None


def _copy_tree(source_root: Path, dest_root: Path) -> int:
    copied = 0
    for item in sorted(source_root.rglob("*")):
        if item.is_dir():
            continue
        rel = item.relative_to(source_root)
        dest = dest_root / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        _link_or_copy_file(item, dest)
        copied += 1
    return copied


def _link_or_copy_file(source: Path, destination: Path) -> None:
    destination.unlink(missing_ok=True)
    try:
        os.link(source, destination)
    except OSError:
        shutil.copy2(source, destination)


def _strip_codex_compression_suffix(path: Path) -> Path:
    for suffix in (".gz", ".zst"):
        if path.name.endswith(f".jsonl{suffix}"):
            return path.with_name(path.name[: -len(suffix)])
    return path


def _iter_codex_session_files(root: Path) -> list[Path]:
    files = {
        path
        for pattern in ("*.jsonl", "*.jsonl.gz", "*.jsonl.zst")
        for path in root.rglob(pattern)
        if path.is_file() and not path.name.endswith(".jsonl.index.json")
    }
    return sorted(files)


def _selected_fields(value: dict, names: tuple[str, ...]) -> dict:
    return {name: value[name] for name in names if name in value}


def _project_codex_user_message(value: object) -> str:
    if not isinstance(value, str):
        return ""
    stripped = value.lstrip()
    for prefix in CODEX_SYSTEM_INJECTED_PREFIXES:
        if stripped.startswith(prefix):
            return prefix
    return "user"


def _project_codex_record(obj: dict) -> dict:
    projected = _selected_fields(obj, ("timestamp", "time", "created_at", "type", "model", "model_name", "usage"))
    obj_type = obj.get("type")
    payload = obj.get("payload")
    if isinstance(payload, dict):
        if obj_type == "session_meta":
            payload_fields = (
                "id",
                "forked_from_id",
                "source",
                "thread_source",
                "cwd",
                "model_provider",
                "agent_nickname",
            )
        elif obj_type == "turn_context":
            payload_fields = ("type", "model", "model_name", "model_info", "turn_id")
        else:
            payload_fields = ("type", "model", "model_name", "model_info", "info", "turn_id")
        projected_payload = _selected_fields(payload, payload_fields)
        if obj_type == "token_usage_record":
            projected_payload.update(_selected_fields(payload, ("response_id", "thread_id", "service_tier")))
            if isinstance(payload.get("usage"), dict):
                projected_payload["usage"] = _selected_fields(payload["usage"], CODEX_USAGE_RECORD_FIELDS)
        if obj_type == "world_state" and isinstance(payload.get("state"), dict):
            model = payload["state"].get("model")
            if isinstance(model, str):
                projected_payload["state"] = {"model": model}
        if obj_type == "event_msg" and payload.get("type") == "thread_settings_applied":
            if isinstance(payload.get("thread_settings"), dict):
                projected_payload["thread_settings"] = _selected_fields(payload["thread_settings"], ("service_tier",))
        if obj_type == "event_msg" and payload.get("type") == "user_message":
            projected_payload["message"] = _project_codex_user_message(payload.get("message"))
        projected["payload"] = projected_payload

    for container_name in ("data", "result", "response"):
        container = obj.get(container_name)
        if not isinstance(container, dict) or not isinstance(container.get("usage"), dict):
            continue
        projected[container_name] = _selected_fields(
            container,
            ("timestamp", "time", "created_at", "model", "model_name", "usage"),
        )
    return projected


@contextmanager
def _open_codex_session_text(path: Path):
    if path.name.endswith(".gz"):
        with gzip.open(path, "rt", encoding="utf-8", errors="replace") as handle:
            yield handle
        return
    if path.name.endswith(".zst"):
        if shutil.which("zstd"):
            process = subprocess.Popen(
                ["zstd", "-dq", "-c", "--", str(path)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            assert process.stdout is not None
            handle = io.TextIOWrapper(process.stdout, encoding="utf-8", errors="replace")
            try:
                yield handle
            finally:
                handle.close()
                try:
                    returncode = process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    if process.stderr:
                        process.stderr.close()
                    raise
                stderr = process.stderr.read().decode("utf-8", errors="replace") if process.stderr else ""
                if process.stderr:
                    process.stderr.close()
                if returncode != 0:
                    raise subprocess.CalledProcessError(returncode, process.args, stderr=stderr)
            return
        with io.StringIO(openclaw_decompress(path.read_bytes()).decode("utf-8", errors="replace")) as handle:
            yield handle
        return
    with path.open("r", encoding="utf-8", errors="replace") as handle:
        yield handle


def build_codex_projection_file(source_path: Path, dest_path: Path) -> dict[str, int]:
    accel = globals().get("_native_project_file")
    if accel is not None:
        native_result = accel(source_path, dest_path, client="codex")
        if native_result is not None:
            return native_result

    lines: list[str] = []
    token_events = 0
    with _open_codex_session_text(source_path) as handle:
        for raw in handle:
            obj = _json_load(raw)
            if obj is None:
                continue
            payload = obj.get("payload") if isinstance(obj.get("payload"), dict) else {}
            if obj.get("type") == "event_msg" and payload.get("type") == "token_count":
                token_events += 1
            lines.append(json.dumps(_project_codex_record(obj), ensure_ascii=False, separators=(",", ":")))

    dest_path.parent.mkdir(parents=True, exist_ok=True)
    with dest_path.open("w", encoding="utf-8") as handle:
        if lines:
            handle.write("\n".join(lines))
            handle.write("\n")
    return {
        "source_bytes": source_path.stat().st_size,
        "dest_bytes": dest_path.stat().st_size,
        "token_events": token_events,
    }


def _openclaw_projected_relative_path(source_root: Path, file_path: Path) -> Path:
    rel = file_path.relative_to(source_root)
    name = rel.name
    if name == "openclaw-agent.sqlite" or name.endswith(".jsonl") or ".reset." in name:
        return rel
    normalized_name = f"{name.replace('.jsonl', '__jsonl__')}.jsonl"
    return Path(*rel.parts[:-1]) / "_normalized" / normalized_name


def _project_openclaw_record(obj: dict) -> dict:
    return openclaw_project_record(obj)


def _build_openclaw_projection_file(source_path: Path, dest_path: Path) -> dict[str, int]:
    if source_path.name == "openclaw-agent.sqlite":
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source_path, dest_path)
        return {"source_bytes": source_path.stat().st_size, "dest_bytes": dest_path.stat().st_size}
    if openclaw_is_codex_rollout(source_path):
        return build_codex_projection_file(source_path, dest_path)
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    with dest_path.open("w", encoding="utf-8") as dst:
        for raw in openclaw_read_text(source_path).split("\n"):
            raw = raw.rstrip("\r")
            if not raw.strip():
                continue
            try:
                obj = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if not isinstance(obj, dict):
                continue
            dst.write(json.dumps(openclaw_project_record(obj), ensure_ascii=False, separators=(",", ":")))
            dst.write("\n")
    return {"source_bytes": source_path.stat().st_size, "dest_bytes": dest_path.stat().st_size}


def _projection_state_path(machine_root: Path) -> Path:
    return machine_root / LOCAL_PROJECTION_STATE_NAME


def _projection_roots_manifest_path(machine_root: Path) -> Path:
    return machine_root / LOCAL_PROJECTION_ROOTS_MANIFEST_NAME


def _projection_inventory_path(machine_root: Path) -> Path:
    return machine_root / LOCAL_PROJECTION_INVENTORY_NAME


def _load_json_file(path: Path) -> object:
    return json.loads(path.read_text(encoding="utf-8"))


def _write_json_file(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)


def local_home_projection_root(config: VaultConfig) -> Path:
    return config.paths.import_root / LOCAL_HOME_IMPORT_NAME


def antigravity_config_root(config: VaultConfig) -> Path:
    return local_home_projection_root(config) / ".source-cache" / "tokscale"


def antigravity_cache_root(config: VaultConfig) -> Path:
    return antigravity_config_root(config) / "antigravity-cache"


def _zcode_usage_cache_path(config: VaultConfig) -> Path:
    return local_home_projection_root(config) / ".source-cache" / "zcode" / "model-usage.jsonl"


def _write_bytes_if_changed(path: Path, payload: bytes) -> bool:
    if path.is_file() and path.read_bytes() == payload:
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_bytes(payload)
    temporary.replace(path)
    return True


def _zcode_usage_key(payload: dict[str, object]) -> str:
    usage_id = payload.get("usageId")
    if isinstance(usage_id, str) and usage_id:
        return f"id:{usage_id}"
    return "legacy:" + "\x1f".join(
        str(payload.get(field) or "")
        for field in ("sessionId", "model", "timestamp")
    )


def _prepare_zcode_usage_projection(config: VaultConfig) -> str:
    source_db = config.paths.home / ".zcode" / "cli" / "db" / "db.sqlite"
    destination = _zcode_usage_cache_path(config)
    if not source_db.is_file():
        return "cached" if destination.is_file() else "skipped_unavailable"

    snapshot = destination.with_name(f".{destination.name}.{os.getpid()}.sqlite")
    snapshot.parent.mkdir(parents=True, exist_ok=True)
    snapshot.unlink(missing_ok=True)
    try:
        source_uri = source_db.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(source_uri, uri=True, timeout=10.0)) as source, closing(sqlite3.connect(snapshot, timeout=10.0)) as target:
            source.backup(target)
        with closing(sqlite3.connect(snapshot, timeout=10.0)) as connection:
            rows = connection.execute(
                "SELECT id, session_id, model_id, started_at, "
                "input_tokens, output_tokens, reasoning_tokens, "
                "cache_read_input_tokens, cache_creation_input_tokens, computed_total_tokens "
                "FROM model_usage WHERE COALESCE(input_tokens, 0) "
                "+ COALESCE(output_tokens, 0) + COALESCE(reasoning_tokens, 0) "
                "+ COALESCE(cache_read_input_tokens, 0) "
                "+ COALESCE(cache_creation_input_tokens, 0) > 0 ORDER BY started_at, id"
            ).fetchall()
        if not rows:
            return "cached" if destination.is_file() else "skipped_unavailable"

        records: dict[str, dict[str, object]] = {}
        if destination.is_file():
            for line in destination.read_text(encoding="utf-8").splitlines():
                try:
                    existing = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(existing, dict):
                    records[_zcode_usage_key(existing)] = existing

        for row in rows:
            started_at = max(int(row[3] or 0), 0)
            timestamp = datetime.fromtimestamp(started_at / 1000, UTC).isoformat()
            record: dict[str, object] = {
                "role": "assistant",
                "usageId": str(row[0]),
                "sessionId": str(row[1] or "zcode"),
                "model": str(row[2] or "glm-5.2"),
                "timestamp": timestamp,
                "usage": {
                    "input": max(int(row[4] or 0), 0),
                    "output": max(int(row[5] or 0), 0),
                    "reasoning": max(int(row[6] or 0), 0),
                    "cache_read": max(int(row[7] or 0), 0),
                    "cache_write": max(int(row[8] or 0), 0),
                    "total": max(int(row[9] or 0), 0),
                },
            }
            records.pop(
                "legacy:" + "\x1f".join(str(record.get(field) or "") for field in ("sessionId", "model", "timestamp")),
                None,
            )
            records[_zcode_usage_key(record)] = record
        ordered = sorted(
            records.values(),
            key=lambda item: (str(item.get("timestamp") or ""), str(item.get("usageId") or "")),
        )
        lines = [json.dumps(record, separators=(",", ":")) for record in ordered]
        _write_bytes_if_changed(destination, ("\n".join(lines) + "\n").encode("utf-8"))
        return "projected"
    except (OSError, sqlite3.Error, ValueError):
        return "cached" if destination.is_file() else "skipped_unavailable"
    finally:
        snapshot.unlink(missing_ok=True)


def _local_home_roots(config: VaultConfig) -> list[DiscoveredRoot]:
    roots: list[DiscoveredRoot] = []
    for client, relative_path in HOME_CLIENT_SOURCE_SPECS:
        source_path = config.paths.home / relative_path
        if not source_path.is_dir():
            continue
        resolved = source_path.resolve()
        digest = hashlib.sha1(str(resolved).encode("utf-8")).hexdigest()[:8]
        roots.append(
            DiscoveredRoot(
                client=client,
                root_id=f"home-{digest}",
                source_path=resolved,
                label="home",
                kind="home_root",
            )
        )
    antigravity_sessions = antigravity_cache_root(config) / "sessions"
    if antigravity_sessions.is_dir():
        roots.append(
            DiscoveredRoot(
                client="antigravity",
                root_id="official-sync-cache",
                source_path=antigravity_sessions.resolve(),
                label="official-sync-cache",
                kind="official_sync_cache",
            )
        )
    zcode_usage = _zcode_usage_cache_path(config)
    if zcode_usage.is_file():
        roots.append(
            DiscoveredRoot(
                client="zcode",
                root_id="sqlite-usage",
                source_path=zcode_usage.resolve(),
                label="sqlite-usage",
                kind="generated_usage",
            )
        )
    return roots


def _iter_local_projection_files(root: DiscoveredRoot, cache_root: Path, dry_run: bool = False) -> list[_LocalProjectionFile]:
    files: list[_LocalProjectionFile] = []
    if root.client == "codex":
        source_shapes: list[tuple[str, Path]] = []
        if (root.source_path / "sessions").is_dir():
            source_shapes.append(("sessions", root.source_path / "sessions"))
        if (root.source_path / "archived_sessions").is_dir():
            source_shapes.append(("archived_sessions", root.source_path / "archived_sessions"))
        for bucket, source_root in source_shapes:
            for source_path in _iter_codex_session_files(source_root):
                files.append(
                    _LocalProjectionFile(
                        client="codex",
                        source_path=source_path,
                        relative_destination=Path("codex") / bucket / root.root_id / _strip_codex_compression_suffix(
                            source_path.relative_to(source_root)
                        ),
                    )
                )
        return files

    if root.client == "gemini":
        source_root = root.source_path / "tmp" if (root.source_path / "tmp").is_dir() else root.source_path
        for source_path in sorted(source_root.rglob("*.json")):
            if source_path.parent.name == "chats":
                files.append(
                    _LocalProjectionFile(
                        client="gemini",
                        source_path=source_path,
                        relative_destination=Path("gemini") / root.root_id / source_path.relative_to(source_root),
                    )
                )
        return files

    if root.client == "openclaw":
        for source_path, relative in openclaw_projection_files(root.source_path, cache_root / root.root_id, dry_run):
            files.append(_LocalProjectionFile(
                client="openclaw", source_path=source_path,
                relative_destination=Path("openclaw") / root.root_id / _openclaw_projected_relative_path(Path(), relative),
            ))
        return files

    if root.client == "antigravity":
        for source_path in sorted(root.source_path.rglob("*.jsonl")):
            files.append(
                _LocalProjectionFile(
                    client="antigravity",
                    source_path=source_path,
                    relative_destination=Path("antigravity") / root.root_id / source_path.relative_to(root.source_path),
                )
            )
        return files

    if root.client in {"antigravity-cli", "antigravity-extension"}:
        for source_path in _iter_antigravity_conversation_files(root.source_path):
            files.append(
                _LocalProjectionFile(
                    client=root.client,
                    source_path=source_path,
                    relative_destination=Path(root.client) / root.root_id / source_path.relative_to(root.source_path),
                )
            )
        return files

    if root.client == "claude":
        for source_path in _iter_claude_session_files(root.source_path):
            files.append(
                _LocalProjectionFile(
                    client="claude",
                    source_path=source_path,
                    relative_destination=Path("claude") / root.root_id / source_path.relative_to(root.source_path),
                )
            )
        return files

    if root.client == "dsh":
        for source_path in _iter_dsh_session_files(root.source_path):
            files.append(
                _LocalProjectionFile(
                    client="dsh",
                    source_path=source_path,
                    relative_destination=Path("dsh") / root.root_id / source_path.relative_to(root.source_path),
                )
            )
        return files

    if root.client == "grok":
        for source_path in _iter_grok_session_files(root.source_path):
            files.append(
                _LocalProjectionFile(
                    client="grok",
                    source_path=source_path,
                    relative_destination=Path("grok") / root.root_id / source_path.relative_to(root.source_path),
                )
            )
        return files

    if root.client == "zcode":
        if root.kind == "generated_usage":
            files.append(
                _LocalProjectionFile(
                    client="zcode",
                    source_path=root.source_path,
                    relative_destination=Path("zcode") / root.root_id / root.source_path.name,
                )
            )
            return files
        source_root = root.source_path / "projects"
        if source_root.is_dir():
            for source_path in sorted(source_root.rglob("*.jsonl")):
                files.append(
                    _LocalProjectionFile(
                        client="zcode",
                        source_path=source_path,
                        relative_destination=Path("zcode") / root.root_id / source_path.relative_to(source_root),
                    )
                )
    return files


def _iter_antigravity_conversation_files(source_root: Path) -> list[Path]:
    files = {
        path
        for pattern in ("*.db", "*.pb", "*.jsonl")
        for path in source_root.rglob(pattern)
        if path.is_file() and not path.name.startswith(".")
    }
    return sorted(files)


def _iter_claude_session_files(source_root: Path) -> list[Path]:
    files: set[Path] = set()
    for sub in ("projects", "transcripts"):
        bucket = source_root / sub
        if bucket.is_dir():
            files.update(p for p in bucket.rglob("*.jsonl") if p.is_file())
    return sorted(files)


def _iter_dsh_session_files(source_root: Path) -> list[Path]:
    files = {
        path
        for pattern in ("*.jsonl", "*.jsonl.zst", "*.jsonl.zstd", "*.jsonl.gz")
        for path in source_root.rglob(pattern)
        if path.is_file()
    }
    return sorted(files)


def _iter_grok_session_files(source_root: Path) -> list[Path]:
    files = {
        path
        for pattern in ("*.jsonl", "summary.json")
        for path in source_root.rglob(pattern)
        if path.is_file() and not path.name.endswith(".lock")
    }
    return sorted(files)


def _sqlite_wal_aware_signature(path: Path) -> dict[str, int]:
    stat = path.stat()
    size = stat.st_size
    mtime_ns = stat.st_mtime_ns
    if path.suffix == ".db":
        wal_path = Path(f"{path}-wal")
        try:
            if wal_path.is_file():
                wal_stat = wal_path.stat()
                size += wal_stat.st_size
                mtime_ns = max(mtime_ns, wal_stat.st_mtime_ns)
        except OSError:
            pass
    return {"size": size, "mtime_ns": mtime_ns}


def _copy_sqlite_or_file(source_path: Path, dest_path: Path) -> dict[str, int]:
    source_bytes = _sqlite_wal_aware_signature(source_path)["size"]
    if source_path.suffix == ".db":
        try:
            with source_path.open("rb") as fh:
                magic = fh.read(16)
        except OSError:
            magic = b""
        if magic.startswith(b"SQLite format 3"):
            if dest_path.exists():
                dest_path.unlink()
            try:
                source_uri = source_path.resolve().as_uri() + "?mode=ro"
                with closing(sqlite3.connect(source_uri, uri=True, timeout=10.0)) as src_conn, closing(
                    sqlite3.connect(dest_path, timeout=10.0)
                ) as dst_conn:
                    src_conn.backup(dst_conn)
                    dst_conn.execute("PRAGMA journal_mode=DELETE").fetchall()
                for suffix in ("-wal", "-shm", "-journal"):
                    dest_path.with_name(dest_path.name + suffix).unlink(missing_ok=True)
                return {
                    "source_bytes": source_bytes,
                    "dest_bytes": dest_path.stat().st_size,
                    "token_events": 0,
                }
            except sqlite3.Error:
                dest_path.unlink(missing_ok=True)
                for suffix in ("-wal", "-shm", "-journal"):
                    dest_path.with_name(dest_path.name + suffix).unlink(missing_ok=True)
                raise
    shutil.copy2(source_path, dest_path)
    return {
        "source_bytes": source_path.stat().st_size,
        "dest_bytes": dest_path.stat().st_size,
        "token_events": 0,
    }


def _local_projection_signature(path: Path) -> dict[str, int]:
    return _sqlite_wal_aware_signature(path)


def _load_local_home_state(path: Path) -> dict[str, object]:
    if not path.is_file():
        return {"schema_version": 1, "files": {}}
    try:
        payload = _load_json_file(path)
    except (OSError, json.JSONDecodeError):
        return {"schema_version": 1, "files": {}}
    if (
        not isinstance(payload, dict)
        or payload.get("projector_version") != CODEX_PROJECTION_VERSION
        or not isinstance(payload.get("files"), dict)
    ):
        return {"schema_version": 1, "files": {}}
    if payload.get("openclaw_projector_version") != OPENCLAW_PROJECTION_VERSION:
        payload["files"] = {
            key: value for key, value in payload["files"].items()
            if not isinstance(value, dict) or value.get("client") != "openclaw"
        }
    return payload


def _project_local_file(item: _LocalProjectionFile, destination: Path) -> dict[str, int]:
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(f".{destination.name}.{os.getpid()}.tmp")
    try:
        if item.client == "codex":
            result = build_codex_projection_file(item.source_path, temporary)
        elif item.client in {"antigravity-cli", "antigravity-extension"}:
            result = _copy_sqlite_or_file(item.source_path, temporary)
        elif item.client in {"gemini", "antigravity", "zcode", "claude", "dsh", "grok"}:
            shutil.copy2(item.source_path, temporary)
            result = {
                "source_bytes": item.source_path.stat().st_size,
                "dest_bytes": temporary.stat().st_size,
                "token_events": 0,
            }
        elif item.client == "openclaw":
            result = _build_openclaw_projection_file(item.source_path, temporary)
            result["token_events"] = 0
        else:
            raise ValueError(f"unsupported local projection client: {item.client}")
        temporary.replace(destination)
        return result
    finally:
        temporary.unlink(missing_ok=True)
        for suffix in ("-wal", "-shm", "-journal"):
            temporary.with_name(temporary.name + suffix).unlink(missing_ok=True)


def _prepare_projection_home(config: VaultConfig) -> None:
    projection_home = config.paths.projection_home
    projection_home.mkdir(parents=True, exist_ok=True)
    for client in LOCAL_HOME_CLIENTS:
        unexpected_root = projection_home / f".{client}"
        if unexpected_root.exists() or unexpected_root.is_symlink():
            raise ValueError(f"projection HOME must not contain a live client root: {unexpected_root}")

    runtime_config_root = projection_home / ".config" / "tokscale"
    runtime_config_root.mkdir(parents=True, exist_ok=True)
    source_config_root = config.paths.home / ".config" / "tokscale"
    for name in ("credentials.json", "device.json"):
        source = source_config_root / name
        destination = runtime_config_root / name
        if not source.is_file():
            continue
        if destination.is_symlink():
            if destination.resolve() == source.resolve():
                continue
            destination.unlink()
        elif destination.exists():
            raise ValueError(f"projection HOME runtime config path already exists: {destination}")
        destination.symlink_to(source)


def refresh_local_home_projection(
    config: VaultConfig,
    *,
    dry_run: bool = False,
    client_statuses: dict[str, str] | None = None,
) -> LocalHomeProjectionResult:
    machine_root = local_home_projection_root(config)
    raw_root = machine_root / ".raw"
    state_path = machine_root / LOCAL_HOME_STATE_NAME
    zcode_status = _prepare_zcode_usage_projection(config) if not dry_run else "planned"
    roots = _local_home_roots(config)
    state = _load_local_home_state(state_path)
    state_files = state["files"]
    assert isinstance(state_files, dict)

    files_seen = 0
    files_written = 0
    files_skipped = 0
    source_bytes_total = 0
    dest_bytes_total = 0
    token_events_total = 0
    seen_clients: set[str] = set()
    statuses = {client: "skipped_unavailable" for client in LOCAL_HOME_CLIENTS}
    statuses["zcode"] = zcode_status
    explicit_statuses = set(client_statuses or {})
    if client_statuses:
        statuses.update(client_statuses)

    pending_writes: list[tuple[_LocalProjectionFile, str, dict[str, int], Path]] = []
    for root in roots:
        seen_clients.add(root.client)
        items = _iter_local_projection_files(root, machine_root / ".source-cache" / "openclaw", dry_run)
        if items and statuses[root.client] == "skipped_unavailable":
            if root.client == "antigravity" and root.client in explicit_statuses:
                pass
            else:
                statuses[root.client] = "cached" if root.client == "antigravity" else "projected"
        for item in items:
            files_seen += 1
            signature = _local_projection_signature(item.source_path)
            source_key = str(item.source_path.resolve())
            destination = raw_root / item.relative_destination
            previous = state_files.get(source_key)
            if (
                isinstance(previous, dict)
                and previous.get("size") == signature["size"]
                and previous.get("mtime_ns") == signature["mtime_ns"]
                and destination.is_file()
            ):
                files_skipped += 1
                continue
            files_written += 1
            if dry_run:
                continue
            pending_writes.append((item, source_key, signature, destination))

    batch_candidates: list[dict[str, str]] = []
    for item, _skey, _sig, destination in pending_writes:
        if item.client == "codex":
            batch_candidates.append(
                {"client": "codex", "source": str(item.source_path), "dest": str(destination)}
            )
        elif (
            item.client == "openclaw"
            and item.source_path.name != "openclaw-agent.sqlite"
            and not openclaw_is_codex_rollout(item.source_path)
        ):
            batch_candidates.append(
                {"client": "openclaw", "source": str(item.source_path), "dest": str(destination)}
            )

    batch_results = (
        native_project_batch(batch_candidates) if len(batch_candidates) >= 2 else None
    )

    sqlite_errors: list[sqlite3.Error] = []
    for item, source_key, signature, destination in pending_writes:
        dest_key = str(destination)
        try:
            if batch_results is not None and dest_key in batch_results and destination.is_file():
                result = batch_results[dest_key]
            else:
                result = _project_local_file(item, destination)
        except sqlite3.Error as exc:
            files_written -= 1
            sqlite_errors.append(exc)
            continue
        source_bytes_total += result["source_bytes"]
        dest_bytes_total += result["dest_bytes"]
        token_events_total += result.get("token_events", 0)
        state_files[source_key] = {
            **signature,
            "client": item.client,
            "destination": dest_key,
            "projected_at": datetime.now(UTC).isoformat(),
        }

    if not dry_run:
        _prepare_projection_home(config)
        roots_manifest = {
            "machine": LOCAL_HOME_IMPORT_NAME,
            "import_name": LOCAL_HOME_IMPORT_NAME,
            "generated_at": datetime.now(UTC).isoformat(),
            "roots": [
                {
                    "root_id": root.root_id,
                    "client": root.client,
                    "source_path": str(root.source_path),
                    "label": root.label,
                    "kind": root.kind,
                }
                for root in roots
            ],
        }
        _write_json_file(machine_root / LOCAL_PROJECTION_ROOTS_MANIFEST_NAME, roots_manifest)
        state.update(
            {
                "schema_version": 1,
                "projector_version": CODEX_PROJECTION_VERSION,
                "openclaw_projector_version": OPENCLAW_PROJECTION_VERSION,
                "status": "partial" if sqlite_errors else "valid",
                "source_home": str(config.paths.home),
                "projection_home": str(config.paths.projection_home),
                "updated_at": datetime.now(UTC).isoformat(),
                "files": state_files,
            }
        )
        _write_json_file(state_path, state)
        if sqlite_errors:
            raise sqlite_errors[0]

    return LocalHomeProjectionResult(
        machine_root=machine_root,
        projection_home=config.paths.projection_home,
        state_path=state_path,
        files_seen=files_seen,
        files_written=files_written,
        files_skipped=files_skipped,
        source_bytes_total=source_bytes_total,
        dest_bytes_total=dest_bytes_total,
        token_events_total=token_events_total,
        clients=tuple(sorted(seen_clients)),
        client_statuses=statuses,
        dry_run=dry_run,
    )


def local_home_projection_payload(result: LocalHomeProjectionResult) -> dict[str, object]:
    return {
        "status": "planned" if result.dry_run else "projected",
        "machine_root": str(result.machine_root),
        "projection_home": str(result.projection_home),
        "state_path": str(result.state_path),
        "files_seen": result.files_seen,
        "files_written": result.files_written,
        "files_skipped": result.files_skipped,
        "source_bytes_total": result.source_bytes_total,
        "dest_bytes_total": result.dest_bytes_total,
        "token_events_total": result.token_events_total,
        "clients": list(result.clients),
        "client_statuses": result.client_statuses,
    }


def _load_current_snapshot_id(machine_root: Path | None) -> str | None:
    if machine_root is None:
        return None
    state_path = _projection_state_path(machine_root)
    if not state_path.is_file():
        return None
    payload = _load_json_file(state_path)
    if not isinstance(payload, dict):
        return None
    snapshot_id = payload.get("current_snapshot_id")
    return snapshot_id if isinstance(snapshot_id, str) and snapshot_id else None


def import_machine_projection(
    config: VaultConfig,
    machine_name: str,
    bundle_dir: Path,
    import_name: str | None = None,
) -> ProjectionBundle:
    bundle_dir = bundle_dir.expanduser().resolve()
    manifest_path = bundle_dir / "manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"projection manifest not found: {manifest_path}")

    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    bundle_name = str(payload.get("bundle", {}).get("name") or "payload.tar.zst")
    bundle_path = bundle_dir / bundle_name
    if not bundle_path.is_file():
        raise FileNotFoundError(f"projection payload not found: {bundle_path}")
    if payload.get("machine") != machine_name:
        raise ValueError(f"bundle machine mismatch: expected {machine_name}, got {payload.get('machine')}")
    actual_sha256 = _sha256_file(bundle_path)
    expected_sha256 = payload.get("bundle", {}).get("sha256")
    if actual_sha256 != expected_sha256:
        raise ValueError(f"bundle sha256 mismatch: expected {expected_sha256}, got {actual_sha256}")

    resolved_import_name = import_name or machine_name
    machine_root = config.paths.import_root / resolved_import_name
    raw_root = machine_root / ".raw"
    machine_root.mkdir(parents=True, exist_ok=True)
    extract_root = machine_root / f".extract-{os.getpid()}"
    if extract_root.exists():
        shutil.rmtree(extract_root)
    extract_root.mkdir(parents=True, exist_ok=True)
    try:
        subprocess.run(["bsdtar", "-xf", str(bundle_path), "-C", str(extract_root)], check=True)

        mode = str(payload.get("mode") or "projection_full")
        if mode == "projection_full":
            for client in LOCAL_HOME_CLIENTS:
                if (extract_root / client).is_dir():
                    # Keep the imported `.raw` tree append-only so Tokscale can
                    # continue submitting historical usage after upstream cleanup.
                    _copy_tree(extract_root / client, raw_root / client)
        elif mode == "projection_delta":
            expected_base_snapshot_id = payload.get("base_snapshot_id")
            current_snapshot_id = _load_current_snapshot_id(machine_root)
            if current_snapshot_id != expected_base_snapshot_id:
                raise ValueError(
                    f"base snapshot mismatch: expected {expected_base_snapshot_id}, got {current_snapshot_id}"
                )
            changed_files = payload.get("changed_files")
            deleted_files = payload.get("deleted_files")
            if not isinstance(changed_files, list) or not isinstance(deleted_files, list):
                raise ValueError(f"invalid delta manifest in {manifest_path}")
            for rel in changed_files:
                if not isinstance(rel, str):
                    raise ValueError(f"invalid changed file entry in {manifest_path}: {rel!r}")
                source_path = extract_root / Path(rel)
                if not source_path.is_file():
                    raise FileNotFoundError(f"projection delta file missing from bundle: {source_path}")
                dest_path = raw_root / Path(rel)
                dest_path.parent.mkdir(parents=True, exist_ok=True)
                _link_or_copy_file(source_path, dest_path)
            for rel in deleted_files:
                if not isinstance(rel, str):
                    raise ValueError(f"invalid deleted file entry in {manifest_path}: {rel!r}")
        else:
            raise ValueError(f"unsupported projection bundle mode: {mode}")

        roots_manifest_path = extract_root / PROJECTION_ROOTS_MANIFEST_NAME
        inventory_path = extract_root / PROJECTION_INVENTORY_NAME
        stored_roots_manifest = _projection_roots_manifest_path(machine_root)
        stored_inventory_path = _projection_inventory_path(machine_root)
        if roots_manifest_path.is_file():
            shutil.copy2(roots_manifest_path, stored_roots_manifest)
        if inventory_path.is_file():
            shutil.copy2(inventory_path, stored_inventory_path)

        _write_json_file(
            _projection_state_path(machine_root),
            {
                "current_snapshot_id": payload.get("snapshot_id"),
                "last_imported_at": datetime.now(UTC).isoformat(),
            },
        )
    finally:
        shutil.rmtree(extract_root, ignore_errors=True)

    projection_state = payload.get("projection_state")
    if not isinstance(projection_state, dict):
        projection_state = {}
    return ProjectionBundle(
        machine_name=machine_name,
        snapshot_id=str(payload.get("snapshot_id")),
        bundle_dir=bundle_dir,
        manifest_path=manifest_path,
        bundle_path=bundle_path,
        roots_manifest_path=stored_roots_manifest,
        inventory_path=stored_inventory_path if stored_inventory_path.exists() else None,
        bundle_bytes=int(payload.get("bundle", {}).get("bytes", 0)),
        mode=mode,
        base_snapshot_id=payload.get("base_snapshot_id") if isinstance(payload.get("base_snapshot_id"), str) else None,
        fallback_reason=payload.get("fallback_reason") if isinstance(payload.get("fallback_reason"), str) else None,
        state_status=(
            projection_state.get("status") if isinstance(projection_state.get("status"), str) else None
        ),
        files_seen=int(projection_state.get("files_seen", 0)),
        files_projected=int(projection_state.get("files_projected", 0)),
        files_reused=int(projection_state.get("files_reused", 0)),
        client_statuses=(
            {str(key): str(value) for key, value in payload["client_statuses"].items()}
            if isinstance(payload.get("client_statuses"), dict)
            else None
        ),
    )


def _remote_helper_source() -> str:
    helper = """
from __future__ import annotations

from datetime import datetime, timezone
import base64
from contextlib import closing, contextmanager
import gzip
import glob
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import tarfile
import tempfile
import time

UTC = timezone.utc

PROJECTION_ROOTS_MANIFEST_NAME = "roots-manifest.json"
PROJECTION_INVENTORY_NAME = "inventory.json"
CODEX_PROJECTION_VERSION = 4
CODEX_USAGE_RECORD_FIELDS = (
    "input_tokens", "output_tokens", "cached_input_tokens", "cache_read_input_tokens",
    "reasoning_output_tokens", "total_tokens", "service_tier",
)
PROJECTION_STATE_SCHEMA_VERSION = 1
CODEX_SYSTEM_INJECTED_PREFIXES = (
    "<environment_context>",
    "<system-reminder>",
    "<user_instructions>",
)

# ANTIGRAVITY_REPAIR_SOURCE

# SHARED_PROJECTION_SOURCE


def _prepare_zcode_usage_projection(source_home, state_dir):
    source_db = source_home / ".zcode" / "cli" / "db" / "db.sqlite"
    destination = state_dir / "source-cache" / "zcode" / "model-usage.jsonl"
    if not source_db.is_file():
        return ("cached" if destination.is_file() else "skipped_unavailable"), destination
    snapshot = destination.with_name(f".{destination.name}.{os.getpid()}.sqlite")
    destination.parent.mkdir(parents=True, exist_ok=True)
    if snapshot.exists():
        snapshot.unlink()
    try:
        source_uri = source_db.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(source_uri, uri=True, timeout=10.0)) as source, closing(sqlite3.connect(snapshot, timeout=10.0)) as target:
            source.backup(target)
        with closing(sqlite3.connect(snapshot, timeout=10.0)) as connection:
            rows = connection.execute(
                "SELECT id, session_id, model_id, started_at, "
                "input_tokens, output_tokens, reasoning_tokens, "
                "cache_read_input_tokens, cache_creation_input_tokens, computed_total_tokens "
                "FROM model_usage WHERE COALESCE(input_tokens, 0) "
                "+ COALESCE(output_tokens, 0) + COALESCE(reasoning_tokens, 0) "
                "+ COALESCE(cache_read_input_tokens, 0) "
                "+ COALESCE(cache_creation_input_tokens, 0) > 0 ORDER BY started_at, id"
            ).fetchall()
        if not rows:
            return ("cached" if destination.is_file() else "skipped_unavailable"), destination
        records = {}
        if destination.is_file():
            for line in destination.read_text(encoding="utf-8").splitlines():
                try:
                    existing = json.loads(line)
                except Exception:
                    continue
                if isinstance(existing, dict):
                    records[_zcode_usage_key(existing)] = existing

        for row in rows:
            started_at = max(int(row[3] or 0), 0)
            timestamp = datetime.fromtimestamp(started_at / 1000, timezone.utc).isoformat()
            record = {
                "role": "assistant",
                "usageId": str(row[0]),
                "sessionId": str(row[1] or "zcode"),
                "model": str(row[2] or "glm-5.2"),
                "timestamp": timestamp,
                "usage": {
                    "input": max(int(row[4] or 0), 0),
                    "output": max(int(row[5] or 0), 0),
                    "reasoning": max(int(row[6] or 0), 0),
                    "cache_read": max(int(row[7] or 0), 0),
                    "cache_write": max(int(row[8] or 0), 0),
                    "total": max(int(row[9] or 0), 0),
                },
            }
            records.pop(
                "legacy:" + "\x1f".join(str(record.get(field) or "") for field in ("sessionId", "model", "timestamp")),
                None,
            )
            records[_zcode_usage_key(record)] = record
        ordered = sorted(
            records.values(),
            key=lambda item: (str(item.get("timestamp") or ""), str(item.get("usageId") or "")),
        )
        lines = [json.dumps(record, separators=(",", ":")) for record in ordered]
        _write_bytes_if_changed(destination, ("\\n".join(lines) + "\\n").encode("utf-8"))
        return "projected", destination
    except (OSError, sqlite3.Error, ValueError):
        return ("cached" if destination.is_file() else "skipped_unavailable"), destination
    finally:
        if snapshot.exists():
            snapshot.unlink()


def _sync_antigravity_cache(package, source_home, state_dir):
    config_dir = state_dir / "source-cache" / "tokscale"
    cache_root = config_dir / "antigravity-cache"
    if not package:
        return "not_requested", cache_root
    env = dict(os.environ)
    env.pop("CODEX_HOME", None)
    env.pop("TOKSCALE_EXTRA_DIRS", None)
    env["HOME"] = str(source_home)
    env["NPM_CONFIG_CACHE"] = str(source_home / ".npm")
    env["TOKSCALE_CONFIG_DIR"] = str(config_dir)
    try:
        completed = subprocess.run(
            ["npx", "-y", package, "antigravity", "sync"],
            env=env,
            text=True,
            capture_output=True,
            timeout=120,
            check=False,
        )
        output = completed.stdout + completed.stderr
        repair = repair_stale_sessions(source_home, output)
        if repair["status"] == "applied":
            retry = subprocess.run(
                ["npx", "-y", package, "antigravity", "sync"],
                env=env,
                text=True,
                capture_output=True,
                timeout=120,
                check=False,
            )
            output = retry.stdout + retry.stderr
            completed = retry
        match = re.search(r"detected connections:\\s*([\\d,]+)", output)
        connections = int(match.group(1).replace(",", "")) if match else 0
        status = "synced" if completed.returncode == 0 and connections > 0 else "skipped_unavailable"
    except (OSError, subprocess.TimeoutExpired):
        status = "skipped_unavailable"
    return status, cache_root


def _json_load(line):
    try:
        value = json.loads(line)
    except Exception:
        return None
    return value if isinstance(value, dict) else None


def _sanitize_slug(value):
    slug = re.sub(r"[^A-Za-z0-9]+", "-", value.strip().lower()).strip("-")
    return slug or "root"


def _expand_user_like(raw, source_home):
    if raw == "~":
        return source_home
    if raw.startswith("~/"):
        return source_home / raw[2:]
    return Path(raw)


def _derive_root_label(path, fallback):
    candidates = [path.name, path.parent.name, fallback]
    for candidate in candidates:
        cleaned = candidate.lstrip(".")
        if cleaned and cleaned not in {"sessions", "archived_sessions", "tmp", "agents"}:
            return cleaned
    return fallback


def _root_id(rule, source_path):
    base_label = rule.get("label") or _derive_root_label(source_path, rule["client"])
    digest = hashlib.sha1(str(source_path).encode("utf-8")).hexdigest()[:8]
    return f"{_sanitize_slug(base_label)}-{digest}"


def discover_machine_roots(rules, source_home):
    discovered = {}
    for rule in rules:
        client = rule["client"]
        if "path" in rule and rule["path"]:
            candidate_paths = [_expand_user_like(rule["path"], source_home)]
        else:
            expanded = _expand_user_like(rule["glob"], source_home)
            candidate_paths = [Path(match) for match in sorted(glob.glob(str(expanded), recursive=True))]
        for candidate in candidate_paths:
            if not candidate.is_dir():
                continue
            resolved = candidate.resolve()
            key = (client, str(resolved))
            if key in discovered:
                continue
            discovered[key] = {
                "client": client,
                "root_id": _root_id(rule, resolved),
                "source_path": resolved,
                "label": rule.get("label"),
                "kind": rule.get("kind"),
            }
    return [discovered[key] for key in sorted(discovered, key=lambda item: (item[0], item[1]))]


def _pack_to_bundle_path(source, bundle_path):
    bundle_path.parent.mkdir(parents=True, exist_ok=True)
    if bundle_path.exists():
        bundle_path.unlink()
    if bundle_path.suffixes[-2:] == [".tar", ".zst"] and shutil.which("zstd"):
        subprocess.run(["bsdtar", "--zstd", "-cf", str(bundle_path), "-C", str(source), "."], check=True)
        return
    with tarfile.open(bundle_path, "w:gz") as tar:
        tar.add(source, arcname=".")


def _sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_json_file(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\\n", encoding="utf-8")


def _add_projection_file(items, client, source_path, relative_destination):
    rel = relative_destination.as_posix()
    existing = items.get(rel)
    if existing is not None and existing["source_path"] != source_path:
        raise RuntimeError(f"projection destination collision: {rel}")
    items[rel] = {
        "client": client,
        "source_path": source_path,
        "destination": rel,
    }


def _build_projection_plan(machine_name, import_name, roots, source_home, state_dir):
    discovered = discover_machine_roots(roots, source_home)
    roots_manifest = {
        "machine": machine_name,
        "import_name": import_name,
        "projector_versions": {"codex": CODEX_PROJECTION_VERSION, "openclaw": OPENCLAW_PROJECTION_VERSION},
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "roots": [],
    }
    items = {}
    for root in discovered:
        roots_manifest["roots"].append(
            {
                "root_id": root["root_id"],
                "client": root["client"],
                "source_path": str(root["source_path"]),
                "label": root.get("label"),
                "kind": root.get("kind"),
            }
        )
        client = root["client"]
        source_path = root["source_path"]
        if client == "codex":
            source_shapes = []
            if (source_path / "sessions").is_dir():
                source_shapes.append(("sessions", source_path / "sessions"))
            if (source_path / "archived_sessions").is_dir():
                source_shapes.append(("archived_sessions", source_path / "archived_sessions"))
            if source_path.name == "sessions":
                source_shapes.append(("sessions", source_path))
            if source_path.name == "archived_sessions":
                source_shapes.append(("archived_sessions", source_path))
            for bucket, source_root in source_shapes:
                for file_path in _iter_codex_session_files(source_root):
                    _add_projection_file(
                        items,
                        client,
                        file_path,
                        Path("codex") / bucket / root["root_id"] / _strip_codex_compression_suffix(
                            file_path.relative_to(source_root)
                        ),
                    )
        elif client == "gemini":
            source_root = source_path / "tmp" if (source_path / "tmp").is_dir() else source_path
            for file_path in sorted(source_root.rglob("*.json")):
                if file_path.parent.name == "chats":
                    _add_projection_file(
                        items,
                        client,
                        file_path,
                        Path("gemini") / root["root_id"] / file_path.relative_to(source_root),
                    )
        elif client == "openclaw":
            for file_path, relative in openclaw_projection_files(
                source_path, state_dir / "source-cache" / "openclaw" / root["root_id"]
            ):
                _add_projection_file(
                    items, client, file_path,
                    Path("openclaw") / root["root_id"] / _openclaw_projected_relative_path(Path(), relative),
                )
        elif client == "antigravity":
            for file_path in sorted(source_path.rglob("*.jsonl")):
                _add_projection_file(
                    items,
                    client,
                    file_path,
                    Path("antigravity") / root["root_id"] / file_path.relative_to(source_path),
                )
        elif client in {"antigravity-cli", "antigravity-extension"}:
            for file_path in _iter_antigravity_conversation_files(source_path):
                _add_projection_file(
                    items,
                    client,
                    file_path,
                    Path(client) / root["root_id"] / file_path.relative_to(source_path),
                )
        elif client == "claude":
            for file_path in _iter_claude_session_files(source_path):
                _add_projection_file(
                    items,
                    client,
                    file_path,
                    Path("claude") / root["root_id"] / file_path.relative_to(source_path),
                )
        elif client == "dsh":
            for file_path in _iter_dsh_session_files(source_path):
                _add_projection_file(
                    items,
                    client,
                    file_path,
                    Path("dsh") / root["root_id"] / file_path.relative_to(source_path),
                )
        elif client == "grok":
            for file_path in _iter_grok_session_files(source_path):
                _add_projection_file(
                    items,
                    client,
                    file_path,
                    Path("grok") / root["root_id"] / file_path.relative_to(source_path),
                )
        elif client == "zcode":
            if root.get("kind") == "generated_usage":
                for file_path in sorted(source_path.glob("*.jsonl")):
                    _add_projection_file(
                        items,
                        client,
                        file_path,
                        Path("zcode") / root["root_id"] / file_path.name,
                    )
            else:
                source_root = source_path / "projects"
                if source_root.is_dir():
                    for file_path in sorted(source_root.rglob("*.jsonl")):
                        _add_projection_file(
                            items,
                            client,
                            file_path,
                            Path("zcode") / root["root_id"] / file_path.relative_to(source_root),
                        )
    return roots_manifest, [items[rel] for rel in sorted(items)]


def _projection_signature(path):
    return _sqlite_wal_aware_signature(path)


def _load_projection_state(path, roots_identity):
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    if not isinstance(payload, dict):
        return None
    if payload.get("schema_version") != PROJECTION_STATE_SCHEMA_VERSION:
        return None
    if payload.get("projector_versions") != {"codex": CODEX_PROJECTION_VERSION, "openclaw": OPENCLAW_PROJECTION_VERSION}:
        return None
    if payload.get("roots_identity") != roots_identity:
        return None
    if not isinstance(payload.get("files"), dict):
        return None
    return payload


def _project_to_blob(item, blob_root):
    source_path = item["source_path"]
    blob_root.mkdir(parents=True, exist_ok=True)
    temp_name = hashlib.sha1(item["destination"].encode("utf-8")).hexdigest()
    temporary = blob_root / f".{os.getpid()}-{temp_name}.tmp"
    for attempt in range(3):
        before = _projection_signature(source_path)
        if temporary.exists():
            temporary.unlink()
        try:
            if item["client"] == "codex":
                result = _build_codex_projection_file(source_path, temporary)
            elif item["client"] in {"antigravity-cli", "antigravity-extension"}:
                try:
                    result = _copy_sqlite_or_file(source_path, temporary)
                except sqlite3.Error:
                    if attempt < 2:
                        time.sleep(0.2)
                        continue
                    raise
            elif item["client"] in {"gemini", "antigravity", "zcode", "claude", "dsh", "grok"}:
                shutil.copy2(source_path, temporary)
                result = {
                    "source_bytes": source_path.stat().st_size,
                    "dest_bytes": temporary.stat().st_size,
                    "token_events": 0,
                }
            elif item["client"] == "openclaw":
                result = _build_openclaw_projection_file(source_path, temporary)
                result["token_events"] = 0
            else:
                raise RuntimeError(f"unsupported projection client: {item['client']}")
            after = _projection_signature(source_path)
            if after != before:
                if attempt < 2:
                    time.sleep(0.2)
                    continue
                raise RuntimeError(f"source changed during projection: {source_path}")
            digest = _sha256_file(temporary)
            blob_path = blob_root / digest
            if blob_path.is_file():
                temporary.unlink()
            else:
                temporary.replace(blob_path)
            return {
                "client": item["client"],
                "source_path": str(source_path),
                "size": before["size"],
                "mtime_ns": before["mtime_ns"],
                "sha256": digest,
                "source_bytes": int(result["source_bytes"]),
                "dest_bytes": int(result["dest_bytes"]),
                "token_events": int(result.get("token_events", 0)),
            }
        finally:
            if temporary.exists():
                temporary.unlink()
            for suffix in ("-wal", "-shm", "-journal"):
                temporary.with_name(temporary.name + suffix).unlink(missing_ok=True)


def _refresh_projection_files(items, previous_state, blob_root):
    previous_files = previous_state.get("files", {}) if previous_state else {}
    current_files = {}
    projected = []
    reused = 0
    for item in items:
        rel = item["destination"]
        signature = _projection_signature(item["source_path"])
        previous = previous_files.get(rel)
        reusable = isinstance(previous, dict)
        if reusable:
            blob_path = blob_root / str(previous.get("sha256") or "")
            reusable = (
                previous.get("source_path") == str(item["source_path"])
                and previous.get("client") == item["client"]
                and previous.get("size") == signature["size"]
                and previous.get("mtime_ns") == signature["mtime_ns"]
                and blob_path.is_file()
                and blob_path.stat().st_size == previous.get("dest_bytes")
            )
        if reusable:
            current_files[rel] = previous
            reused += 1
            continue
        current_files[rel] = _project_to_blob(item, blob_root)
        projected.append(rel)
    deleted = sorted(rel for rel in previous_files if rel not in current_files)
    return current_files, projected, reused, deleted


def _projection_inventory(files):
    return [
        {"path": rel, "sha256": files[rel]["sha256"], "bytes": files[rel]["dest_bytes"]}
        for rel in sorted(files)
    ]


def _summary_for_paths(files, relative_paths):
    return {
        "files_written": len(relative_paths),
        "source_bytes_total": sum(int(files[rel]["source_bytes"]) for rel in relative_paths),
        "dest_bytes_total": sum(int(files[rel]["dest_bytes"]) for rel in relative_paths),
        "token_events_total": sum(int(files[rel].get("token_events", 0)) for rel in relative_paths),
    }


def _materialize_projection(files, blob_root, payload_root, relative_paths):
    for rel in relative_paths:
        source_path = blob_root / files[rel]["sha256"]
        if not source_path.is_file():
            raise FileNotFoundError(f"projection blob missing: {source_path}")
        dest_path = payload_root / Path(rel)
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(str(source_path), str(dest_path))
        except OSError:
            shutil.copy2(source_path, dest_path)


def _write_projection_state(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\\n", encoding="utf-8")
    temporary.replace(path)


def _cleanup_projection_blobs(blob_root, files):
    referenced = {item["sha256"] for item in files.values()}
    if not blob_root.is_dir():
        return
    for path in blob_root.iterdir():
        if path.is_file() and path.name not in referenced:
            path.unlink()


def _inventory_index(inventory):
    index = {}
    for item in inventory:
        rel = item.get("path")
        if isinstance(rel, str):
            index[rel] = item
    return index


def _diff_projection_inventory(previous, current):
    previous_index = _inventory_index(previous)
    current_index = _inventory_index(current)
    changed = sorted(
        rel
        for rel, item in current_index.items()
        if rel not in previous_index or previous_index[rel].get("sha256") != item.get("sha256")
    )
    deleted = sorted(rel for rel in previous_index if rel not in current_index)
    return changed, deleted


def _write_projection_metadata(payload_root, roots_manifest, inventory):
    roots_manifest_path = payload_root / PROJECTION_ROOTS_MANIFEST_NAME
    inventory_path = payload_root / PROJECTION_INVENTORY_NAME
    _write_json_file(roots_manifest_path, roots_manifest)
    _write_json_file(inventory_path, inventory)
    return roots_manifest_path, inventory_path


def _roots_manifest_identity(roots_manifest):
    if not isinstance(roots_manifest, dict):
        return roots_manifest
    return {
        "machine": roots_manifest.get("machine"),
        "import_name": roots_manifest.get("import_name"),
        "projector_versions": roots_manifest.get("projector_versions"),
        "roots": roots_manifest.get("roots"),
    }


def main():
    encoded = os.environ.get("ASV_REQUEST_B64")
    if not encoded:
        raise RuntimeError("missing ASV_REQUEST_B64")
    request = json.loads(base64.b64decode(encoded.encode("ascii")).decode("utf-8"))
    machine_name = request["machine_name"]
    import_name = request.get("import_name") or machine_name
    source_home = Path(request["source_home"]).expanduser().resolve()
    artifact_root = Path(request["artifact_root"]).expanduser().resolve()
    state_root_raw = request.get("state_root")
    prune_previous_bundles = request.get("prune_previous_bundles") is True
    roots = list(request["roots"])
    tokscale_package = request.get("tokscale_package")
    requested_base_snapshot_id = request.get("base_snapshot_id")
    snapshot_id = request.get("snapshot_id") or f"{machine_name}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}"
    bundle_dir = artifact_root / "projection" / machine_name / snapshot_id
    if bundle_dir.exists():
        shutil.rmtree(bundle_dir)
    staging_dir = bundle_dir / ".staging"
    payload_root = staging_dir / "payload"
    payload_root.mkdir(parents=True, exist_ok=True)

    persistent_state = isinstance(state_root_raw, str) and bool(state_root_raw)
    if persistent_state:
        state_dir = Path(state_root_raw).expanduser().resolve() / machine_name / "projection"
    else:
        state_dir = staging_dir / ".projection-state"

    client_statuses = {
        client: "skipped_unavailable"
        for client in (
            "codex",
            "gemini",
            "openclaw",
            "antigravity",
            "antigravity-cli",
            "antigravity-extension",
            "zcode",
            "claude",
            "dsh",
            "grok",
        )
    }
    antigravity_status, antigravity_cache = _sync_antigravity_cache(tokscale_package, source_home, state_dir)
    client_statuses["antigravity"] = antigravity_status
    antigravity_sessions = antigravity_cache / "sessions"
    if antigravity_sessions.is_dir():
        roots.append(
            {
                "client": "antigravity",
                "path": str(antigravity_sessions),
                "label": "official-sync-cache",
                "kind": "official_sync_cache",
            }
        )
    zcode_status, zcode_usage = _prepare_zcode_usage_projection(source_home, state_dir)
    client_statuses["zcode"] = zcode_status
    if zcode_usage.is_file():
        roots.append(
            {
                "client": "zcode",
                "path": str(zcode_usage.parent),
                "label": "sqlite-usage",
                "kind": "generated_usage",
            }
        )

    for rule in roots:
        client = rule["client"]
        source_path = _expand_user_like(rule["path"], source_home)
        if (
            client in {"codex", "gemini", "openclaw", "antigravity-cli", "antigravity-extension", "claude", "dsh", "grok"}
            and source_path.exists()
            and client_statuses.get(client) == "skipped_unavailable"
        ):
            client_statuses[client] = "projected"
    zcode_projects = source_home / ".zcode" / "projects"
    if client_statuses["zcode"] == "skipped_unavailable" and any(zcode_projects.rglob("*.jsonl")):
        client_statuses["zcode"] = "projected"

    roots_manifest, projection_items = _build_projection_plan(machine_name, import_name, roots, source_home, state_dir)
    roots_identity = _roots_manifest_identity(roots_manifest)
    state_path = state_dir / "state.json"
    blob_root = state_dir / "blobs"
    previous_state = _load_projection_state(state_path, roots_identity) if persistent_state else None
    state_status = "incremental" if previous_state is not None else "rebuilt" if persistent_state else "disabled"
    current_files, projected_files, reused_files, state_deleted_files = _refresh_projection_files(
        projection_items,
        previous_state,
        blob_root,
    )
    current_inventory = _projection_inventory(current_files)

    mode = "projection_full"
    resolved_base_snapshot_id = None
    fallback_reason = None
    changed_files = []
    deleted_files = []
    payload_paths = sorted(current_files)

    if isinstance(requested_base_snapshot_id, str) and requested_base_snapshot_id:
        previous_bundle_dir = artifact_root / "projection" / machine_name / requested_base_snapshot_id
        previous_roots_manifest_path = previous_bundle_dir / PROJECTION_ROOTS_MANIFEST_NAME
        previous_inventory_path = previous_bundle_dir / PROJECTION_INVENTORY_NAME
        if not previous_roots_manifest_path.is_file() or not previous_inventory_path.is_file():
            fallback_reason = "missing_base_snapshot"
        else:
            previous_roots_manifest = json.loads(previous_roots_manifest_path.read_text(encoding="utf-8"))
            if _roots_manifest_identity(previous_roots_manifest) != _roots_manifest_identity(roots_manifest):
                fallback_reason = "roots_manifest_changed"
            else:
                previous_inventory = json.loads(previous_inventory_path.read_text(encoding="utf-8"))
                changed_files, deleted_files = _diff_projection_inventory(previous_inventory, current_inventory)
                mode = "projection_delta"
                resolved_base_snapshot_id = requested_base_snapshot_id
                payload_paths = changed_files
    else:
        fallback_reason = "missing_local_state"

    _materialize_projection(current_files, blob_root, payload_root, payload_paths)
    roots_manifest_path, inventory_path = _write_projection_metadata(payload_root, roots_manifest, current_inventory)
    summary = _summary_for_paths(current_files, payload_paths)
    bundle_dir.mkdir(parents=True, exist_ok=True)
    if shutil.which("zstd"):
        bundle_path = bundle_dir / "payload.tar.zst"
    else:
        bundle_path = bundle_dir / "payload.tar.gz"
    _pack_to_bundle_path(payload_root, bundle_path)
    bundle_roots_manifest_path = bundle_dir / PROJECTION_ROOTS_MANIFEST_NAME
    bundle_inventory_path = bundle_dir / PROJECTION_INVENTORY_NAME
    shutil.copy2(roots_manifest_path, bundle_roots_manifest_path)
    shutil.copy2(inventory_path, bundle_inventory_path)
    manifest_payload = {
        "version": 1,
        "mode": mode,
        "machine": machine_name,
        "import_name": import_name,
        "snapshot_id": snapshot_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "bundle": {
            "name": bundle_path.name,
            "bytes": bundle_path.stat().st_size,
            "sha256": _sha256_file(bundle_path),
        },
        "roots_manifest": {"name": bundle_roots_manifest_path.name},
        "inventory": {
            "name": bundle_inventory_path.name,
            "bytes": bundle_inventory_path.stat().st_size,
            "sha256": _sha256_file(bundle_inventory_path),
        },
        "summary": summary,
        "projection_state": {
            "status": state_status,
            "files_seen": len(projection_items),
            "files_projected": len(projected_files),
            "files_reused": reused_files,
            "files_deleted": len(state_deleted_files),
        },
        "client_statuses": client_statuses,
    }
    if resolved_base_snapshot_id is not None:
        manifest_payload["base_snapshot_id"] = resolved_base_snapshot_id
    if fallback_reason is not None:
        manifest_payload["fallback_reason"] = fallback_reason
    if mode == "projection_delta":
        manifest_payload["changed_files"] = changed_files
        manifest_payload["deleted_files"] = deleted_files
    manifest_path = bundle_dir / "manifest.json"
    _write_json_file(manifest_path, manifest_payload)
    shutil.rmtree(staging_dir)
    if persistent_state:
        _write_projection_state(
            state_path,
            {
                "schema_version": PROJECTION_STATE_SCHEMA_VERSION,
                "projector_versions": {"codex": CODEX_PROJECTION_VERSION, "openclaw": OPENCLAW_PROJECTION_VERSION},
                "roots_identity": roots_identity,
                "current_snapshot_id": snapshot_id,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "files": current_files,
            },
        )
        _cleanup_projection_blobs(blob_root, current_files)
    if prune_previous_bundles:
        for sibling in bundle_dir.parent.iterdir():
            if sibling.is_dir() and sibling != bundle_dir:
                shutil.rmtree(sibling)
    print(
        json.dumps(
            {
                "machine_name": machine_name,
                "snapshot_id": snapshot_id,
                "bundle_dir": str(bundle_dir),
                "manifest_path": str(manifest_path),
                "bundle_path": str(bundle_path),
                "bundle_bytes": bundle_path.stat().st_size,
                "mode": mode,
                "base_snapshot_id": resolved_base_snapshot_id,
                "fallback_reason": fallback_reason,
                "state_status": state_status,
                "files_seen": len(projection_items),
                "files_projected": len(projected_files),
                "files_reused": reused_files,
                "client_statuses": client_statuses,
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
"""
    repair_source = "\n\n".join(
        [
            f"STALE_SESSION_MIN_AGE_SECONDS = {STALE_SESSION_MIN_AGE_SECONDS!r}",
            f"_SESSION_ID_RE = re.compile({_SESSION_ID_RE.pattern!r})",
            f"_SESSION_WARNING_RE = re.compile({_SESSION_WARNING_RE.pattern!r}, re.IGNORECASE)",
            *(
                inspect.getsource(function)
                for function in (
                    _parse_timestamp,
                    _is_stale,
                    _tree_is_stale,
                    _entry_is_stale,
                    stale_session_ids,
                    _write_json_atomically,
                    _sha256,
                    repair_stale_sessions,
                )
            ),
        ]
    )
    helper = helper.replace("# ANTIGRAVITY_REPAIR_SOURCE", repair_source, 1)
    shared = inspect.getsource(openclaw).replace("from __future__ import annotations", "")
    projection_source = "\n\n".join(
        inspect.getsource(function)
        for function in (
            _selected_fields,
            _project_codex_user_message,
            _project_codex_record,
            _open_codex_session_text,
            build_codex_projection_file,
            _openclaw_projected_relative_path,
            _write_bytes_if_changed,
            _zcode_usage_key,
            _strip_codex_compression_suffix,
            _iter_codex_session_files,
            _iter_antigravity_conversation_files,
            _iter_claude_session_files,
            _iter_dsh_session_files,
            _iter_grok_session_files,
            _sqlite_wal_aware_signature,
            _copy_sqlite_or_file,
            _build_openclaw_projection_file,
        )
    )
    projection_source += "\n\n_build_codex_projection_file = build_codex_projection_file"
    helper = helper.replace("# SHARED_PROJECTION_SOURCE", projection_source, 1)
    return helper.replace("import tarfile", "import tarfile\n" + shared, 1)


def fleet_projection_request(
    machine_name: str,
    *,
    snapshot_id: str,
    base_snapshot_id: str | None = None,
    tokscale_package: str | None = None,
) -> tuple[str, str]:
    artifact_root = ".local/state/agent-session-vault/fleet-jobs"
    remote_artifact_root = f"~/{artifact_root}"
    artifact_path = f"{artifact_root}/projection/{machine_name}/{snapshot_id}"
    encoded = base64.b64encode(
        json.dumps(
            {
                "machine_name": machine_name,
                "import_name": machine_name,
                "snapshot_id": snapshot_id,
                "source_home": "~",
                "artifact_root": remote_artifact_root,
                "state_root": "~/.local/state/agent-session-vault/projection-state",
                "roots": [
                    {
                        "client": client,
                        "path": f"~/{relative_path}",
                        "glob": None,
                        "label": "home",
                        "kind": "home_root",
                    }
                    for client, relative_path in HOME_CLIENT_SOURCE_SPECS
                ],
                "tokscale_package": tokscale_package,
                "base_snapshot_id": base_snapshot_id,
                "prune_previous_bundles": True,
            },
            sort_keys=True,
        ).encode("utf-8")
    ).decode("ascii")
    helper = _remote_helper_source()
    helper = helper.replace(
        "from __future__ import annotations",
        "from __future__ import annotations\n"
        f"import os\nos.environ['ASV_REQUEST_B64'] = {encoded!r}",
        1,
    )
    return helper, artifact_path
