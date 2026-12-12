"""Privacy-preserving OpenClaw inputs for Tokscale's native parser.

This module is also embedded in Fleet's standalone projection job. Keep it
standard-library-only; zstd is the same runtime used by Vault's archive jobs.
"""
from __future__ import annotations

import ctypes
import ctypes.util
from contextlib import closing, contextmanager
import gzip
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile


OPENCLAW_PROJECTION_VERSION = 3
_SQLITE_TIMEOUT_SECONDS = 10.0
_ZSTD_TIMEOUT_SECONDS = 30


def openclaw_decompress(payload: bytes, expected_size: int | None = None) -> bytes:
    limit = 64 * 1024 * 1024
    if expected_size is not None and not 0 < expected_size <= limit:
        raise ValueError("invalid OpenClaw decoded payload size")
    library = ctypes.util.find_library("zstd")
    if library:
        zstd = ctypes.CDLL(library)
        zstd.ZSTD_getFrameContentSize.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
        zstd.ZSTD_getFrameContentSize.restype = ctypes.c_ulonglong
        size = expected_size or zstd.ZSTD_getFrameContentSize(payload, len(payload))
        if 0 < size <= limit:
            zstd.ZSTD_decompress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t]
            zstd.ZSTD_decompress.restype = ctypes.c_size_t
            buffer = ctypes.create_string_buffer(size)
            actual = zstd.ZSTD_decompress(buffer, size, payload, len(payload))
            if actual > size or (expected_size is not None and actual != expected_size):
                raise ValueError("invalid OpenClaw zstd payload")
            return buffer.raw[:actual]
    # Streaming frames may not advertise a decoded length.
    with tempfile.TemporaryFile() as source, tempfile.TemporaryFile() as target:
        source.write(payload)
        source.seek(0)
        subprocess.run(
            ["zstd", "-dq", "-c"],
            stdin=source,
            stdout=target,
            check=True,
            timeout=_ZSTD_TIMEOUT_SECONDS,
        )
        target.seek(0)
        decoded = target.read(limit + 1)
    if len(decoded) > limit or (expected_size is not None and len(decoded) != expected_size):
        raise ValueError("invalid OpenClaw decoded payload size")
    return decoded


def openclaw_project_record(event: dict) -> dict:
    result = {key: event[key] for key in ("type", "id", "parentId", "timestamp") if key in event}
    kind = event.get("type")
    if kind == "message":
        message = event.get("message")
        if isinstance(message, dict):
            result["message"] = {
                key: message[key] for key in (
                    "role", "api", "provider", "model", "usage", "timestamp", "idempotencyKey",
                ) if key in message
            }
    elif kind == "model_change":
        result.update({key: event[key] for key in ("modelId", "provider") if key in event})
    elif kind == "custom" and event.get("customType") == "model-snapshot":
        result["customType"] = "model-snapshot"
        data = event.get("data", {})
        if isinstance(data, dict):
            result["data"] = {key: data[key] for key in ("modelId", "provider") if key in data}
    return result


def openclaw_is_codex_rollout(path: Path) -> bool:
    parts = path.parts
    for index, part in enumerate(parts):
        if index and parts[index - 1] == "agent":
            if part == "codex-home":
                return len(parts) > index + 1 and parts[index + 1] in {"sessions", "archived_sessions"}
            if part == "cli-auth" and parts[index + 1:index + 2] == ("codex",):
                return len(parts) > index + 3 and parts[index + 3] in {"sessions", "archived_sessions"}
    return False


def openclaw_read_text(path: Path) -> str:
    if path.suffix == ".zst":
        return openclaw_decompress(path.read_bytes()).decode("utf-8")
    if path.suffix == ".gz":
        return gzip.decompress(path.read_bytes()).decode("utf-8")
    return path.read_text(encoding="utf-8")


def _openclaw_watermark_path(destination: Path) -> Path:
    return destination.with_name(f".{destination.name}.watermark.json")


def _openclaw_source_signature(source: Path) -> dict[str, int]:
    st = source.stat()
    wal_path = source.with_name(source.name + "-wal")
    try:
        wal_st = wal_path.stat()
    except FileNotFoundError:
        wal_st = None
    return {
        "source_size": st.st_size,
        "source_mtime_ns": st.st_mtime_ns,
        "source_inode": st.st_ino,
        "source_ctime_ns": st.st_ctime_ns,
        "wal_size": wal_st.st_size if wal_st else 0,
        "wal_mtime_ns": wal_st.st_mtime_ns if wal_st else 0,
        "wal_inode": wal_st.st_ino if wal_st else 0,
        "wal_ctime_ns": wal_st.st_ctime_ns if wal_st else 0,
    }


def _openclaw_load_watermark(destination: Path) -> dict | None:
    if not destination.is_file():
        return None
    watermark_path = _openclaw_watermark_path(destination)
    if not watermark_path.is_file():
        return None
    try:
        dest_st = destination.stat()
        payload = json.loads(watermark_path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return None
    if not isinstance(payload, dict):
        return None
    if payload.get("projector_version") != OPENCLAW_PROJECTION_VERSION:
        return None
    if not isinstance(payload.get("rows"), dict):
        return None
    if (payload.get("dest_inode"), payload.get("dest_size"), payload.get("dest_mtime_ns")) != (
        dest_st.st_ino, dest_st.st_size, dest_st.st_mtime_ns,
    ):
        return None
    return payload


def _openclaw_write_watermark(destination: Path, payload: dict) -> None:
    watermark_path = _openclaw_watermark_path(destination)
    fd, filename = tempfile.mkstemp(dir=destination.parent)
    temporary = Path(filename)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, separators=(",", ":"))
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        temporary.replace(watermark_path)
    finally:
        temporary.unlink(missing_ok=True)


@contextmanager
def _openclaw_projection_lock(destination: Path):
    # The standalone Fleet job runs on Windows as well as POSIX hosts.
    with destination.with_name(f".{destination.name}.lock").open("a+b") as handle:
        if os.name == "nt":
            import msvcrt

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield


def _openclaw_changed_rows(cursor, table, previous, current):
    # OpenClaw can repair an earlier row while appending a new one. Check the
    # stored bytes before decompressing, even when the old last row still exists.
    prior = previous.pop(table, None)
    if not isinstance(prior, dict):
        prior = {}
    fingerprints = current[table] = {}
    for rowid, *metadata, payload in cursor:
        if payload is None:
            continue
        digest = hashlib.blake2b(digest_size=16)
        digest.update(json.dumps(metadata, separators=(",", ":")).encode())
        digest.update(payload if isinstance(payload, bytes) else payload.encode())
        key = str(rowid)
        fingerprints[key] = digest.hexdigest()
        if prior.pop(key, None) != fingerprints[key]:
            yield (*metadata, payload)


def _openclaw_files_equal(first: Path, second: Path) -> bool:
    try:
        if first.stat().st_size != second.stat().st_size:
            return False
        with first.open("rb") as left, second.open("rb") as right:
            while True:
                left_chunk = left.read(1024 * 1024)
                right_chunk = right.read(1024 * 1024)
                if left_chunk != right_chunk:
                    return False
                if not left_chunk:
                    return True
    except OSError:
        return False


def openclaw_prepare_sqlite(source: Path, destination: Path) -> None:
    """Snapshot WAL, retain analytics history, and expose no live client tables."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    with _openclaw_projection_lock(destination):
        _openclaw_refresh_sqlite(source, destination)


def _openclaw_refresh_sqlite(source: Path, destination: Path) -> None:
    source_sig = _openclaw_source_signature(source)
    watermark = _openclaw_load_watermark(destination)
    if watermark is not None and all(watermark.get(key) == value for key, value in source_sig.items()):
        return

    records: dict[tuple[str, str], tuple[int, str, int | float]] = {}
    sessions: dict[str, tuple[object, ...]] = {}
    records_changed = not destination.is_file()

    def add(session_id, sequence, event, created_at):
        nonlocal records_changed
        projected = openclaw_project_record(event)
        kind = projected.get("type")
        message = projected.get("message", {})
        if kind == "message":
            if message.get("role") != "assistant" or not isinstance(message.get("usage"), dict):
                return
        elif kind != "model_change" and projected.get("customType") != "model-snapshot":
            return
        text = json.dumps(projected, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        # Preserve rewound/deleted history and changed event usage. Identical
        # copies in archives/live rows collapse; Tokscale also dedups forks.
        identity = hashlib.sha256(text.encode("utf-8")).hexdigest()
        key = (session_id, identity)
        prev = records.get(key)
        if prev is None or prev[1] != text or prev[2] != created_at:
            records_changed = True
        records[key] = (sequence, text, created_at)

    if destination.is_file():
        with closing(sqlite3.connect(destination, timeout=_SQLITE_TIMEOUT_SECONDS)) as previous:
            sessions.update({row[0]: row[1:] for row in previous.execute("SELECT * FROM session_windows")})
            if watermark is not None:
                for sid, seq, text, created_at in previous.execute("SELECT * FROM transcript_events"):
                    identity = hashlib.sha256(text.encode("utf-8")).hexdigest()
                    records[(sid, identity)] = (seq, text, created_at)
            else:
                for sid, seq, text, created_at in previous.execute("SELECT * FROM transcript_events"):
                    add(sid, seq, json.loads(text), created_at)
                records_changed = True

    before_sessions = dict(sessions)
    previous_rows = watermark["rows"] if watermark else {}
    current_rows: dict[str, dict[str, str]] = {}

    def save_progress():
        dest_st = destination.stat()
        _openclaw_write_watermark(destination, {
            "projector_version": OPENCLAW_PROJECTION_VERSION,
            "dest_inode": dest_st.st_ino,
            "dest_size": dest_st.st_size,
            "dest_mtime_ns": dest_st.st_mtime_ns,
            **source_sig,
            "rows": current_rows,
        })

    with tempfile.TemporaryDirectory(prefix=".openclaw-", dir=destination.parent) as temporary:
        # Pin one WAL read snapshot across all queries. Never copy unrelated
        # private tables or the entire live database to the projection cache.
        with closing(
            sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True, timeout=_SQLITE_TIMEOUT_SECONDS)
        ) as database:
            database.execute("BEGIN")
            tables = {row[0] for row in database.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            for table in ("sessions", "session_windows"):
                if table in tables:
                    sessions.update({row[0]: row[1:] for row in database.execute(
                        f"SELECT session_id, model_provider, model FROM {table}"
                    )})
            if "transcript_events" in tables:
                columns = {row[1] for row in database.execute("PRAGMA table_info(transcript_events)")}
                compressed = "event_zstd" in columns
                size = "event_utf8_bytes" if "event_utf8_bytes" in columns else "NULL"
                body_expr = "coalesce(event_json, event_zstd)" if compressed else "event_json"
                cursor = database.execute(
                    f"SELECT rowid, session_id, seq, created_at, event_json IS NULL, {size}, {body_expr} "
                    "FROM transcript_events ORDER BY rowid"
                )
                for sid, seq, created_at, zipped, size, body in _openclaw_changed_rows(
                    cursor, "transcript_events", previous_rows, current_rows
                ):
                    text = openclaw_decompress(body, size) if zipped else body
                    add(sid, seq, json.loads(text), created_at)

            for table in ("session_transcript_archives", "session_transcript_cold_archives"):
                if table not in tables:
                    continue
                encoding_expr = "encoding" if table == "session_transcript_archives" else "'zstd'"
                cursor = database.execute(
                    f"SELECT rowid, session_id, {encoding_expr}, archive_blob FROM {table} "
                    "WHERE archive_blob IS NOT NULL ORDER BY rowid"
                )
                for sid, encoding, blob in _openclaw_changed_rows(cursor, table, previous_rows, current_rows):
                    payload = openclaw_decompress(blob) if encoding == "zstd" else blob
                    for seq, line in enumerate(payload.decode("utf-8").split("\n")):
                        line = line.rstrip("\r")
                        if line.strip():
                            try:
                                event = json.loads(line)
                            except json.JSONDecodeError:
                                continue
                            if not isinstance(event, dict):
                                continue
                            timestamp = event.get("message", {}).get("timestamp", 0)
                            add(sid, seq, event, timestamp if isinstance(timestamp, (int, float)) else 0)

        if destination.is_file() and watermark is not None and not records_changed and sessions == before_sessions:
            save_progress()
            return

        output = Path(temporary) / "projection.sqlite"
        with closing(sqlite3.connect(output, timeout=_SQLITE_TIMEOUT_SECONDS)) as target, target:
            target.executescript(
                "CREATE TABLE session_windows(session_id TEXT PRIMARY KEY,model_provider TEXT,model TEXT);"
                "CREATE TABLE transcript_events(session_id TEXT,seq INTEGER,event_json TEXT,created_at INTEGER,"
                "PRIMARY KEY(session_id,seq));"
            )
            target.executemany("INSERT INTO session_windows VALUES(?,?,?)", [
                (sid, *metadata) for sid, metadata in sorted(sessions.items())
            ])
            sequence_by_session = {}
            for (sid, identity), (_, text, created_at) in sorted(
                records.items(), key=lambda item: (item[0][0], item[1][2], item[1][0], item[0][1])
            ):
                seq = sequence_by_session.get(sid, 0)
                sequence_by_session[sid] = seq + 1
                target.execute("INSERT INTO transcript_events VALUES(?,?,?,?)", (sid, seq, text, created_at))
        if not destination.is_file() or not _openclaw_files_equal(destination, output):
            with output.open("rb") as handle:
                os.fsync(handle.fileno())
            output.replace(destination)
        with closing(
            sqlite3.connect(destination.resolve().as_uri() + "?mode=ro", uri=True, timeout=_SQLITE_TIMEOUT_SECONDS)
        ) as written:
            if written.execute("SELECT COUNT(*) FROM transcript_events").fetchone()[0] != len(records):
                raise sqlite3.DatabaseError("Incomplete OpenClaw projection")
        save_progress()


def openclaw_projection_files(source_root: Path, cache_root: Path, dry_run: bool = False):
    agents = source_root / "agents" if (source_root / "agents").is_dir() else source_root
    for path in sorted(agents.rglob("*")):
        if not path.is_file():
            continue
        relative = path.relative_to(agents)
        if path.name == "openclaw-agent.sqlite" and path.parent.name == "agent":
            cached = cache_root / relative
            if not dry_run:
                openclaw_prepare_sqlite(path, cached)
            yield path if dry_run else cached, relative
        elif ".jsonl" in path.name:
            # Codex home logs/history are not OpenClaw transcripts.
            if ("codex-home" in relative.parts or "cli-auth" in relative.parts) and not openclaw_is_codex_rollout(path):
                continue
            yield path, relative
