"""Incremental SQLite FTS5 cross-machine session search index for OPL Session Vault."""

from __future__ import annotations

import contextlib
import fcntl
import gzip
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
from typing import Any, Iterator
import uuid

from .config import VaultConfig


SESSION_EXTENSIONS = (".jsonl", ".jsonl.gz", ".jsonl.zst", ".json")


class SearchIndexDecompressionError(RuntimeError):
    """Raised when a compressed session archive fails decompression and must not poison the FTS watermark."""


def default_search_db_path(config: VaultConfig) -> Path:
    return config.paths.workspace_root / "search" / "sessions_fts5.sqlite3"


def _infer_client_and_machine(file_path: Path, root_label: str, root_path: Path) -> tuple[str, str]:
    rel = file_path.relative_to(root_path).as_posix() if file_path.is_relative_to(root_path) else file_path.as_posix()
    lower = f"{root_label}/{rel}".lower()
    if "codex" in lower:
        client = "codex"
    elif "claude" in lower:
        client = "claude"
    elif "antigravity" in lower or "gemini" in lower:
        client = "antigravity"
    elif "openclaw" in lower:
        client = "openclaw"
    else:
        client = "other"

    parts = rel.split("/")
    machine_id = "local"
    if root_label == "import" and len(parts) > 1:
        machine_id = parts[0]
    elif root_label.startswith("source:"):
        machine_id = root_label.split(":", 1)[1] or "local"
    return client, machine_id


def _iter_lines(file_path: Path) -> Iterator[str]:
    name = file_path.name.lower()
    if name.endswith(".jsonl.gz"):
        try:
            with gzip.open(file_path, "rt", encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    yield line
        except (gzip.BadGzipFile, EOFError, OSError) as exc:
            raise SearchIndexDecompressionError(f"gzip decode failed for {file_path}: {exc}") from exc
        return
    if name.endswith(".jsonl.zst"):
        std_zstd = None
        try:
            from compression import zstd as _std_zstd  # type: ignore[import-not-found]
            std_zstd = _std_zstd
        except ImportError:
            std_zstd = None

        if std_zstd is not None:
            try:
                raw = std_zstd.decompress(file_path.read_bytes())
            except Exception as exc:
                raise SearchIndexDecompressionError(f"zstd decode failed for {file_path}: {exc}") from exc
            yield from (line.rstrip("\r") for line in raw.decode("utf-8", errors="replace").split("\n"))
            return

        try:
            proc = subprocess.run(
                ["zstd", "-dc", "--", str(file_path)],
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
        except (FileNotFoundError, subprocess.TimeoutExpired, OSError) as exc:
            raise SearchIndexDecompressionError(f"zstd invocation failed for {file_path}: {exc}") from exc
        if proc.returncode != 0:
            detail = (proc.stderr or "").strip()
            raise SearchIndexDecompressionError(
                f"zstd exited {proc.returncode} for {file_path}" + (f": {detail}" if detail else "")
            )
        yield from (line.rstrip("\r") for line in proc.stdout.split("\n"))
        return
    with file_path.open("r", encoding="utf-8", errors="replace") as fh:
        yield from fh


def _extract_text_from_value(val: Any) -> str:
    if isinstance(val, str):
        return val
    if isinstance(val, list):
        parts = []
        for item in val:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                txt = item.get("text") or item.get("content") or item.get("input_text") or item.get("output_text")
                if txt:
                    parts.append(_extract_text_from_value(txt))
        return "\n".join(p for p in parts if p)
    if isinstance(val, dict):
        for key in ("text", "content", "message", "summary", "prompt", "output"):
            if key in val:
                got = _extract_text_from_value(val[key])
                if got:
                    return got
    return ""


def _extract_chunks_from_file(file_path: Path) -> tuple[str, str, list[tuple[str, str]]]:
    """Return (session_id, last_timestamp, [(role, content), ...])."""
    session_id = file_path.name.split(".jsonl")[0].split(".json")[0]
    last_ts = ""
    chunks: list[tuple[str, str]] = []

    if file_path.name.lower().endswith(".json") and not file_path.name.lower().endswith(".jsonl"):
        obj = json.loads(file_path.read_text(encoding="utf-8", errors="replace"))
        if isinstance(obj, dict):
            session_id = str(obj.get("session_id") or obj.get("id") or session_id)
            last_ts = str(obj.get("updated_at") or obj.get("timestamp") or obj.get("created_at") or "")
            msgs = obj.get("messages") or obj.get("turns") or obj.get("items")
            if isinstance(msgs, list):
                for m in msgs:
                    if isinstance(m, dict):
                        role = str(m.get("role") or m.get("type") or "message")
                        txt = _extract_text_from_value(m).strip()
                        if txt:
                            chunks.append((role, txt[:8000]))
            else:
                txt = _extract_text_from_value(obj).strip()
                if txt:
                    chunks.append(("document", txt[:8000]))
        return session_id, last_ts, chunks

    for raw_line in _iter_lines(file_path):
        line = raw_line.strip()
        if not line or not line.startswith("{"):
            continue
        try:
            rec = json.loads(line)
        except Exception:
            continue
        if not isinstance(rec, dict):
            continue
        if rec.get("session_id") or rec.get("conversation_id") or rec.get("sessionId"):
            session_id = str(rec.get("session_id") or rec.get("conversation_id") or rec.get("sessionId"))
        ts = rec.get("timestamp") or rec.get("created_at") or rec.get("time")
        if isinstance(ts, str) and ts:
            last_ts = ts
        payload = rec.get("payload") if isinstance(rec.get("payload"), dict) else rec
        role = str(payload.get("role") or rec.get("role") or rec.get("type") or "entry")
        txt = _extract_text_from_value(payload).strip()
        if txt:
            chunks.append((role, txt[:8000]))
    return session_id, last_ts, chunks


def _candidate_roots(config: VaultConfig, extra_roots: list[Path] | None = None) -> list[tuple[str, Path]]:
    roots: list[tuple[str, Path]] = []
    if extra_roots:
        for idx, r in enumerate(extra_roots):
            rp = r.expanduser().resolve(strict=False)
            if rp.exists():
                roots.append((f"explicit:{idx}", rp))
        return roots

    for label, candidate in (
        ("projection", config.paths.projection_home),
        ("import", config.paths.import_root),
    ):
        if candidate.is_dir():
            roots.append((label, candidate))
    for src in config.archive.source_paths:
        sp = Path(src.path).expanduser()
        if sp.exists():
            roots.append((f"source:{src.label}", sp))
    return roots


def _init_schema(conn: sqlite3.Connection, *, wal_mode: bool = True) -> None:
    conn.execute("PRAGMA busy_timeout=10000;")
    conn.execute("PRAGMA journal_mode=WAL;" if wal_mode else "PRAGMA journal_mode=DELETE;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS indexed_files (
            file_path TEXT PRIMARY KEY,
            mtime_ns INTEGER NOT NULL,
            size_bytes INTEGER NOT NULL,
            client TEXT NOT NULL,
            machine_id TEXT NOT NULL,
            session_id TEXT NOT NULL,
            chunk_count INTEGER NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE VIRTUAL TABLE IF NOT EXISTS session_chunks_fts USING fts5(
            file_path UNINDEXED,
            session_id,
            client,
            machine_id,
            timestamp UNINDEXED,
            role UNINDEXED,
            content,
            tokenize='unicode61'
        )
        """
    )


def _validate_schema(conn: sqlite3.Connection) -> None:
    tables = {
        row[0]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
    }
    if not {"indexed_files", "session_chunks_fts"} <= tables:
        raise sqlite3.DatabaseError("search index schema validation failed")
    conn.execute("SELECT COUNT(*) FROM indexed_files").fetchone()
    conn.execute("SELECT COUNT(*) FROM session_chunks_fts").fetchone()


def _fsync_file(path: Path) -> None:
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _fsync_dir(directory: Path) -> None:
    try:
        dir_fd = os.open(str(directory), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(dir_fd)
    except OSError:
        pass
    finally:
        os.close(dir_fd)


def _cleanup_sqlite_sidecars(db_path: Path) -> None:
    for suffix in ("-wal", "-shm", "-journal"):
        db_path.with_name(db_path.name + suffix).unlink(missing_ok=True)


@contextlib.contextmanager
def _search_index_lock(target_db: Path, *, blocking: bool = True) -> Iterator[bool]:
    lock_path = target_db.with_name(f".{target_db.name}.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+", encoding="utf-8") as lock_file:
        flags = fcntl.LOCK_EX if blocking else (fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            fcntl.flock(lock_file.fileno(), flags)
        except BlockingIOError:
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def refresh_search_index(
    config: VaultConfig,
    *,
    db_path: Path | None = None,
    roots: list[Path] | None = None,
    force_rebuild: bool = False,
    blocking: bool = True,
) -> dict[str, Any]:
    target_db = (db_path or default_search_db_path(config)).expanduser()
    target_db.parent.mkdir(parents=True, exist_ok=True)

    with _search_index_lock(target_db, blocking=blocking) as acquired:
        if not acquired:
            return {
                "db_path": str(target_db),
                "busy": True,
                "indexed_files": 0,
                "skipped_files": 0,
                "removed_files": 0,
                "failed_files": 0,
                "indexed_chunks": 0,
                "total_files": 0,
                "total_chunks": 0,
            }

        use_staging = force_rebuild or not target_db.is_file()
        staging_db = (
            target_db.with_name(f".{target_db.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.staging")
            if use_staging
            else target_db
        )
        conn: sqlite3.Connection | None = None
        try:
            conn = sqlite3.connect(staging_db, timeout=10.0, isolation_level=None)
            _init_schema(conn, wal_mode=not use_staging)

            existing = (
                {}
                if use_staging
                else {
                    row[0]: (int(row[1]), int(row[2]))
                    for row in conn.execute("SELECT file_path, mtime_ns, size_bytes FROM indexed_files").fetchall()
                }
            )
            seen_paths: set[str] = set()
            skipped_files = 0
            failed_files = 0
            staged_updates: list[tuple[str, int, int, str, str, str, str, list[tuple[str, str]]]] = []

            # Phase 1: Parse and validate file stability OUTSIDE SQLite write lock
            for label, root in _candidate_roots(config, extra_roots=roots):
                files = [root] if root.is_file() else sorted(root.rglob("*"))
                for fp in files:
                    if not fp.is_file() or fp.name.startswith("."):
                        continue
                    lower_name = fp.name.lower()
                    if not any(lower_name.endswith(ext) for ext in SESSION_EXTENSIONS):
                        continue
                    if lower_name in ("state.json", "manifest.json", "config.json", "package.json"):
                        continue
                    key = str(fp.resolve(strict=False))
                    if key in seen_paths:
                        continue
                    seen_paths.add(key)
                    try:
                        st = fp.stat()
                    except OSError:
                        continue
                    if existing.get(key) == (st.st_mtime_ns, st.st_size):
                        skipped_files += 1
                        continue

                    client, machine_id = _infer_client_and_machine(fp, label, root if root.is_dir() else root.parent)
                    stable_read = False
                    session_id = ""
                    last_ts = ""
                    chunks: list[tuple[str, str]] = []
                    final_mtime_ns = st.st_mtime_ns
                    final_size = st.st_size

                    for _attempt in range(2):
                        try:
                            pre_st = fp.stat()
                            pre_sig = (pre_st.st_mtime_ns, pre_st.st_size, pre_st.st_ino)
                            session_id, last_ts, chunks = _extract_chunks_from_file(fp)
                            post_st = fp.stat()
                            post_sig = (post_st.st_mtime_ns, post_st.st_size, post_st.st_ino)
                        except (SearchIndexDecompressionError, json.JSONDecodeError, OSError):
                            failed_files += 1
                            stable_read = False
                            break
                        if pre_sig == post_sig:
                            final_mtime_ns, final_size = post_st.st_mtime_ns, post_st.st_size
                            stable_read = True
                            break

                    if not stable_read:
                        continue

                    staged_updates.append(
                        (key, final_mtime_ns, final_size, client, machine_id, session_id, last_ts, chunks)
                    )

            stale_keys = sorted(set(existing) - seen_paths) if roots is None else []
            indexed_files = len(staged_updates)
            removed_files = len(stale_keys)
            indexed_chunks = sum(len(item[7]) for item in staged_updates)

            # Phase 2: Commit batch updates atomically inside BEGIN IMMEDIATE
            if staged_updates or stale_keys:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    for key, mtime_ns, size_bytes, client, machine_id, session_id, last_ts, chunks in staged_updates:
                        conn.execute("DELETE FROM session_chunks_fts WHERE file_path = ?", (key,))
                        conn.execute("DELETE FROM indexed_files WHERE file_path = ?", (key,))
                        if chunks:
                            conn.executemany(
                                """
                                INSERT INTO session_chunks_fts (file_path, session_id, client, machine_id, timestamp, role, content)
                                VALUES (?, ?, ?, ?, ?, ?, ?)
                                """,
                                [(key, session_id, client, machine_id, last_ts, role, content) for role, content in chunks],
                            )
                        conn.execute(
                            """
                            INSERT INTO indexed_files (file_path, mtime_ns, size_bytes, client, machine_id, session_id, chunk_count)
                            VALUES (?, ?, ?, ?, ?, ?, ?)
                            """,
                            (key, mtime_ns, size_bytes, client, machine_id, session_id, len(chunks)),
                        )
                    for key in stale_keys:
                        conn.execute("DELETE FROM session_chunks_fts WHERE file_path = ?", (key,))
                        conn.execute("DELETE FROM indexed_files WHERE file_path = ?", (key,))
                    conn.execute("COMMIT")
                except BaseException:
                    conn.execute("ROLLBACK")
                    raise

            _validate_schema(conn)
            total_row = conn.execute("SELECT COUNT(*), COALESCE(SUM(chunk_count), 0) FROM indexed_files").fetchone()
            conn.close()
            conn = None

            if use_staging:
                _fsync_file(staging_db)
                if target_db.is_file():
                    try:
                        with contextlib.closing(sqlite3.connect(target_db, timeout=1.0)) as old_conn:
                            old_conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                    except sqlite3.Error:
                        pass
                    for suffix in ("-wal", "-shm"):
                        target_db.with_name(target_db.name + suffix).unlink(missing_ok=True)
                os.replace(staging_db, target_db)
                _fsync_dir(target_db.parent)
        finally:
            if conn is not None:
                conn.close()
            if use_staging:
                staging_db.unlink(missing_ok=True)
                _cleanup_sqlite_sidecars(staging_db)

    return {
        "db_path": str(target_db),
        "indexed_files": indexed_files,
        "skipped_files": skipped_files,
        "removed_files": removed_files,
        "failed_files": failed_files,
        "indexed_chunks": indexed_chunks,
        "total_files": int(total_row[0] or 0) if total_row else 0,
        "total_chunks": int(total_row[1] or 0) if total_row else 0,
    }


def _sanitize_fts_query(raw_query: str) -> str:
    tokens = [tok for tok in re.split(r"\s+", raw_query.strip()) if tok]
    if not tokens:
        raise ValueError("Search query must not be empty.")
    quoted = ['"' + tok.replace('"', '""') + '"' for tok in tokens]
    return " AND ".join(quoted)


def search_sessions(
    config: VaultConfig,
    query: str,
    *,
    client: str | None = None,
    machine_id: str | None = None,
    limit: int = 20,
    reindex: bool = True,
    db_path: Path | None = None,
    roots: list[Path] | None = None,
) -> dict[str, Any]:
    target_db = (db_path or default_search_db_path(config)).expanduser()
    index_stats = None
    if not target_db.is_file():
        index_stats = refresh_search_index(config, db_path=target_db, roots=roots, blocking=True)
    elif reindex:
        index_stats = refresh_search_index(config, db_path=target_db, roots=roots, blocking=False)

    fts_expr = _sanitize_fts_query(query)
    capped_limit = max(1, min(100, int(limit)))

    clauses = ["session_chunks_fts MATCH ?"]
    params: list[Any] = [fts_expr]
    if client and client != "all":
        clauses.append("client = ?")
        params.append(client.lower())
    if machine_id:
        clauses.append("machine_id = ?")
        params.append(machine_id)
    params.append(capped_limit)

    where_sql = " AND ".join(clauses)
    conn = sqlite3.connect(f"file:{target_db.as_posix()}?mode=ro", uri=True, timeout=10.0)
    try:
        conn.execute("PRAGMA busy_timeout=10000;")
        rows = conn.execute(
            f"""
            SELECT
                session_id,
                client,
                machine_id,
                timestamp,
                role,
                file_path,
                snippet(session_chunks_fts, 6, '[', ']', ' … ', 28) AS snippet_text,
                bm25(session_chunks_fts) AS score
            FROM session_chunks_fts
            WHERE {where_sql}
            ORDER BY score ASC
            LIMIT ?
            """,
            params,
        ).fetchall()
    finally:
        conn.close()

    hits = [
        {
            "session_id": r[0],
            "client": r[1],
            "machine_id": r[2],
            "timestamp": r[3],
            "role": r[4],
            "file_path": r[5],
            "snippet": r[6],
            "bm25_score": round(float(r[7]), 4),
        }
        for r in rows
    ]
    return {
        "query": query,
        "fts_expression": fts_expr,
        "db_path": str(target_db),
        "count": len(hits),
        "hits": hits,
        **({"index": index_stats} if index_stats is not None else {}),
    }
