from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from threading import Event

import pytest

from agent_session_vault import openclaw
from agent_session_vault.config import load_config
from agent_session_vault.openclaw import openclaw_prepare_sqlite
from agent_session_vault.projection import (
    _build_openclaw_projection_file,
    _remote_helper_source,
    fleet_projection_request,
    import_machine_projection,
    local_home_projection_root,
    refresh_local_home_projection,
)
from agent_session_vault.views import build_tokscale_view


def _compress(text: str) -> bytes:
    return subprocess.run(["zstd", "-q", "-c"], input=text.encode(), capture_output=True, check=True).stdout


def _event(identity="a1", timestamp=1791331200000):
    return {
        "type": "message", "id": identity, "timestamp": "2026-10-07T00:00:00Z",
        "message": {
            "role": "assistant", "model": "deepseek-flash", "provider": "gflab",
            "timestamp": timestamp,
            "usage": {"input": 100, "output": 25, "cacheRead": 200, "reasoningTokens": 5},
            "content": [{"type": "text", "text": "private-conversation"}],
            "diagnostics": {"private": "private-diagnostics"},
        },
    }


def _database(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path)
    connection.executescript(
        "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;"
        "CREATE TABLE session_windows(session_id TEXT PRIMARY KEY, model_provider TEXT, model TEXT);"
        "INSERT INTO session_windows VALUES('session-a','gflab','deepseek-flash');"
        "CREATE TABLE transcript_events(session_id TEXT,seq INTEGER,event_json TEXT,created_at INTEGER,"
        "event_zstd BLOB,event_utf8_bytes INTEGER);"
        "CREATE TABLE auth_profile_store(secret TEXT);"
        "INSERT INTO auth_profile_store VALUES('private-credential');"
        "CREATE TABLE session_transcript_archives(session_id TEXT,encoding TEXT,archive_blob BLOB);"
        "CREATE TABLE session_transcript_cold_archives(session_id TEXT,archive_blob BLOB);"
    )
    connection.commit()
    return connection


def _insert(connection, seq, event, compressed=False):
    text = json.dumps(event)
    connection.execute("INSERT INTO transcript_events VALUES(?,?,?,?,?,?)", (
        "session-a", seq, None if compressed else text, 1791331200000 + seq,
        _compress(text) if compressed else None, len(text.encode()) if compressed else None,
    ))
    connection.commit()


def _config(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text("[paths]\n" + "\n".join(
        f'{key} = "{tmp_path / value}"' for key, value in {
            "home": "home", "import_root": "imports", "projection_home": "projection-home",
            "local_workspace_extras": "extras", "stable_root": "stable",
        }.items()
    ))
    return load_config(path)


def _rows(path):
    with sqlite3.connect(path) as connection:
        return [json.loads(row[0]) for row in connection.execute("SELECT event_json FROM transcript_events ORDER BY seq")]


def test_sqlite_wal_compression_archives_privacy_and_history(tmp_path):
    source = tmp_path / "live.sqlite"
    destination = tmp_path / "cache" / "openclaw-agent.sqlite"
    with _database(source) as connection:
        _insert(connection, 1, {"type": "model_change", "modelId": "deepseek-flash", "provider": "gflab"}, True)
        _insert(connection, 2, _event(), True)
        _insert(connection, 3, _event("a2", 1791331201000))
        connection.execute("INSERT INTO session_transcript_archives VALUES(?,?,?)", (
            "session-a", "zstd", _compress(json.dumps(_event("archived", 1791331199000))),
        ))
        connection.execute("INSERT INTO session_transcript_cold_archives VALUES(?,?)", (
            "session-a", _compress(json.dumps(_event("cold", 1791331198000))),
        ))
        connection.commit()
        openclaw_prepare_sqlite(source, destination)
        assert {row.get("id") for row in _rows(destination)} == {None, "a1", "a2", "archived", "cold"}
        assert b"private-" not in destination.read_bytes()
        original = destination.read_bytes()
        openclaw_prepare_sqlite(source, destination)
        assert destination.read_bytes() == original
        connection.execute("DELETE FROM transcript_events")
        connection.execute("DELETE FROM session_transcript_archives")
        connection.execute("DELETE FROM session_transcript_cold_archives")
        connection.commit()
        _insert(connection, 4, _event("new", 1791331202000))
        openclaw_prepare_sqlite(source, destination)
        assert {row.get("id") for row in _rows(destination)} == {None, "a1", "a2", "archived", "cold", "new"}


def test_sqlite_skips_transcript_rows_without_a_payload(tmp_path):
    source = tmp_path / "live.sqlite"
    destination = tmp_path / "cache" / "openclaw-agent.sqlite"
    with _database(source) as connection:
        connection.execute(
            "INSERT INTO transcript_events VALUES(?,?,?,?,?,?)",
            ("session-a", 1, None, 1791331200001, None, 168),
        )
        _insert(connection, 2, _event("available"), True)
        connection.commit()

        openclaw_prepare_sqlite(source, destination)

        assert {row.get("id") for row in _rows(destination)} == {"available"}


@pytest.mark.parametrize("suffix", [".zst", ".gz", ""])
def test_archives_decode_and_remote_projector_matches_local(tmp_path, suffix):
    source = tmp_path / f"session-a.jsonl.deleted.2026-10-07{suffix}"
    text = json.dumps(_event()) + "\n"
    source.write_bytes(_compress(text) if suffix == ".zst" else gzip.compress(text.encode()) if suffix else text.encode())
    local = tmp_path / "local.jsonl"
    remote = tmp_path / "remote.jsonl"
    _build_openclaw_projection_file(source, local)
    namespace = {"__name__": "projection_helper_test"}
    exec(compile(_remote_helper_source(), "<remote>", "exec"), namespace)
    namespace["_build_openclaw_projection_file"](source, remote)
    assert local.read_bytes() == remote.read_bytes()
    row = json.loads(local.read_text())
    assert row["id"] == "a1"
    assert row["message"]["usage"]["cacheRead"] == 200
    assert "private-" not in local.read_text()


def test_local_projection_native_scan_layout_and_wal_refresh(tmp_path):
    config = _config(tmp_path)
    source = config.paths.home / ".openclaw/agents/main/agent/openclaw-agent.sqlite"
    with _database(source) as connection:
        _insert(connection, 1, _event(), True)
        first = refresh_local_home_projection(config)
        second = refresh_local_home_projection(config)
        assert first.files_written == 1
        assert second.files_written == 0
        projected = next((local_home_projection_root(config) / ".raw/openclaw").rglob("openclaw-agent.sqlite"))
        roots = [root for client, root in build_tokscale_view(config).extra_dirs if client == "openclaw"]
        assert projected == roots[0] / "main/agent/openclaw-agent.sqlite"
        _insert(connection, 2, _event("a2", 1791331201000))
        third = refresh_local_home_projection(config)
        assert third.files_written == 1
        assert len(_rows(projected)) == 2


def test_fleet_embeds_sqlite_collector_and_keeps_deleted_history(tmp_path):
    config = _config(tmp_path)
    source_home = tmp_path / "source-home"
    source = source_home / ".openclaw/agents/main/agent/openclaw-agent.sqlite"
    with _database(source) as connection:
        _insert(connection, 1, _event(), True)
        previous = None
        for index in range(3):
            script, _ = fleet_projection_request("node-a", snapshot_id=f"run-{index}", base_snapshot_id=previous)
            run = subprocess.run(
                [sys.executable, "-"], input=script, text=True, capture_output=True, check=True,
                env={**os.environ, "HOME": str(source_home)}, timeout=20,
            )
            payload = json.loads(run.stdout)
            imported = import_machine_projection(config, "node-a", Path(payload["bundle_dir"]))
            previous = imported.snapshot_id
            if index == 0:
                revised = _event()
                revised["message"]["usage"]["input"] = 925
                connection.execute("UPDATE transcript_events SET event_zstd = ?", (_compress(json.dumps(revised)),))
                connection.commit()
            elif index == 1:
                connection.execute("DELETE FROM transcript_events")
                connection.commit()
                _insert(connection, 2, _event("a2", 1791331201000))
        projected = next((config.paths.import_root / "node-a/.raw/openclaw").rglob("openclaw-agent.sqlite"))
        assert {row["id"] for row in _rows(projected)} == {"a1", "a2"}
        assert {row["message"]["usage"]["input"] for row in _rows(projected)} == {100, 925}


def test_failed_decode_does_not_replace_valid_projection(tmp_path):
    source = tmp_path / "live.sqlite"
    target = tmp_path / "cache/openclaw-agent.sqlite"
    with _database(source) as connection:
        _insert(connection, 1, _event())
        openclaw_prepare_sqlite(source, target)
        before = target.read_bytes()
        connection.execute("INSERT INTO transcript_events VALUES('session-a',2,NULL,1,?,10)", (b"corrupt",))
        connection.commit()
        with pytest.raises((ValueError, subprocess.CalledProcessError)):
            openclaw_prepare_sqlite(source, target)
        assert target.read_bytes() == before


def test_agent_owned_codex_rollout_uses_codex_projection(tmp_path):
    source = tmp_path / "main/agent/codex-home/sessions/rollout.jsonl"
    source.parent.mkdir(parents=True)
    source.write_text("\n".join(json.dumps(row) for row in [
        {"type": "turn_context", "payload": {"model": "deepseek-flash", "private": "private-prompt"}},
        {"type": "event_msg", "payload": {"type": "token_count", "info": {
            "last_token_usage": {"input_tokens": 123, "output_tokens": 4},
        }}},
    ]) + "\n")
    projected = tmp_path / "projected.jsonl"
    _build_openclaw_projection_file(source, projected)
    assert "private-prompt" not in projected.read_text()
    rows = [json.loads(line) for line in projected.read_text().splitlines()]
    assert rows[0]["payload"]["model"] == "deepseek-flash"
    assert rows[1]["payload"]["info"]["last_token_usage"]["input_tokens"] == 123


def test_projection_dry_run_never_snapshots_live_database(tmp_path):
    config = _config(tmp_path)
    source = config.paths.home / ".openclaw/agents/main/agent/openclaw-agent.sqlite"
    with _database(source) as connection:
        _insert(connection, 1, _event(), True)
        result = refresh_local_home_projection(config, dry_run=True)
        assert result.files_seen == 1
        assert not config.paths.import_root.exists()


def test_openclaw_projector_upgrade_keeps_other_clients_incremental(tmp_path):
    config = _config(tmp_path)
    codex = config.paths.home / ".codex/sessions/rollout.jsonl"
    codex.parent.mkdir(parents=True)
    codex.write_text('{"type":"event_msg","payload":{"type":"token_count"}}\n')
    transcript = config.paths.home / ".openclaw/agents/main/sessions/session-a.jsonl"
    transcript.parent.mkdir(parents=True)
    transcript.write_text(json.dumps(_event()) + "\n")
    first = refresh_local_home_projection(config)
    state = json.loads(first.state_path.read_text())
    state.pop("openclaw_projector_version")
    first.state_path.write_text(json.dumps(state))
    second = refresh_local_home_projection(config)
    assert second.files_written == 1
    assert second.files_skipped == 1


def test_se009_incremental_watermark_skips_redundant_decompression(tmp_path, monkeypatch):
    import agent_session_vault.openclaw as openclaw_mod

    source = tmp_path / "live.sqlite"
    destination = tmp_path / "cache" / "openclaw-agent.sqlite"
    decompress_calls = 0
    real_decompress = openclaw_mod.openclaw_decompress

    def counted_decompress(payload: bytes, expected_size: int | None = None) -> bytes:
        nonlocal decompress_calls
        decompress_calls += 1
        return real_decompress(payload, expected_size)

    monkeypatch.setattr(openclaw_mod, "openclaw_decompress", counted_decompress)

    with _database(source) as connection:
        _insert(connection, 1, _event("e1", 1791331200001), True)
        _insert(connection, 2, _event("e2", 1791331200002), True)
        connection.execute(
            "INSERT INTO session_transcript_archives VALUES(?,?,?)",
            ("session-a", "zstd", _compress(json.dumps(_event("arc1", 1791331199000)))),
        )
        connection.commit()

        openclaw_prepare_sqlite(source, destination)
        assert decompress_calls == 3
        assert {row.get("id") for row in _rows(destination)} == {"e1", "e2", "arc1"}

        # 1) Unchanged source + WAL short-circuits via stat watermark with zero decompressions
        decompress_calls = 0
        before_mtime = destination.stat().st_mtime_ns
        openclaw_prepare_sqlite(source, destination)
        assert decompress_calls == 0
        assert destination.stat().st_mtime_ns == before_mtime

        # 2) Appending one new compressed transcript row decompresses ONLY the delta row (not old rows or archives)
        _insert(connection, 3, _event("e3", 1791331200003), True)
        openclaw_prepare_sqlite(source, destination)
        assert decompress_calls == 1
        assert {row.get("id") for row in _rows(destination)} == {"e1", "e2", "e3", "arc1"}

        # 3) Appending a non-analytics user row updates watermark without rewriting destination
        decompress_calls = 0
        dest_mtime_before_user = destination.stat().st_mtime_ns
        _insert(
            connection,
            4,
            {"type": "message", "id": "u1", "message": {"role": "user", "content": "hello"}},
            True,
        )
        openclaw_prepare_sqlite(source, destination)
        assert decompress_calls == 1
        assert destination.stat().st_mtime_ns == dest_mtime_before_user


@pytest.mark.parametrize("append", [False, True])
def test_in_place_correction_preserves_history_even_during_append(tmp_path, append):
    source, target = tmp_path / "live.sqlite", tmp_path / "cache.sqlite"
    with _database(source) as db:
        _insert(db, 1, _event())
        _insert(db, 2, _event("tail"), True)
        openclaw_prepare_sqlite(source, target)
        revised = _event()
        revised["message"]["usage"]["input"] = 925
        db.execute("UPDATE transcript_events SET event_json = ? WHERE seq = 1", (json.dumps(revised),))
        if append:
            _insert(db, 3, _event("new"), True)
        db.commit()
        openclaw_prepare_sqlite(source, target)
        rows = _rows(target)
        assert {r["message"]["usage"]["input"] for r in rows if r["id"] == "a1"} == {100, 925}
        assert len(rows) == 3 + int(append)
        assert "private-" not in openclaw._openclaw_watermark_path(target).read_text()


def test_watermark_upgrade_and_same_size_archive_replacement(tmp_path):
    source, target = tmp_path / "live.sqlite", tmp_path / "cache.sqlite"
    with _database(source) as db:
        db.execute("INSERT INTO session_transcript_archives VALUES(?,?,?)", (
            "session-a", "jsonl", json.dumps(_event("one")).encode(),
        ))
        db.commit()
        openclaw_prepare_sqlite(source, target)
        for identity in ("two", "end"):
            db.execute("UPDATE session_transcript_archives SET archive_blob=?", (json.dumps(_event(identity)).encode(),))
            db.commit()
            if identity == "end":
                old = openclaw._openclaw_watermark_path(target)
                payload = json.loads(old.read_text())
                payload.update(openclaw._openclaw_source_signature(source), projector_version=2)
                payload.pop("rows")
                old.write_text(json.dumps(payload))
            openclaw_prepare_sqlite(source, target)
        assert {r["id"] for r in _rows(target)} == {"one", "two", "end"}


def test_interrupted_progress_does_not_lose_history_or_duplicate_on_retry(tmp_path, monkeypatch):
    source, target = tmp_path / "live.sqlite", tmp_path / "cache.sqlite"
    with _database(source) as db:
        _insert(db, 1, _event("old"))
        openclaw_prepare_sqlite(source, target)
        _insert(db, 2, _event("once"))

        def interrupted(*args):
            raise OSError("interrupted after replacement")

        with monkeypatch.context() as patch:
            patch.setattr(openclaw, "_openclaw_write_watermark", interrupted)
            with pytest.raises(OSError, match="interrupted"):
                openclaw_prepare_sqlite(source, target)
        db.execute("DELETE FROM transcript_events")
        db.commit()
        _insert(db, 2, _event("reused"))
        openclaw_prepare_sqlite(source, target)
        openclaw_prepare_sqlite(source, target)
        assert sorted(r["id"] for r in _rows(target)) == ["old", "once", "reused"]


def test_waiting_refresh_reopens_latest_history_after_writer_commits(tmp_path, monkeypatch):
    source, target = tmp_path / "live.sqlite", tmp_path / "cache.sqlite"
    entered, resume, waiting = Event(), Event(), Event()
    project = openclaw.openclaw_project_record

    def paused(event):
        if event.get("id") == "first":
            entered.set()
            assert resume.wait(5)
        return project(event)

    def second_refresh():
        waiting.set()
        openclaw_prepare_sqlite(source, target)

    monkeypatch.setattr(openclaw, "openclaw_project_record", paused)
    with _database(source) as db, ThreadPoolExecutor(max_workers=2) as pool:
        _insert(db, 1, _event("first"))
        first = pool.submit(openclaw_prepare_sqlite, source, target)
        try:
            assert entered.wait(5)
            db.execute("DELETE FROM transcript_events")
            _insert(db, 1, _event("second"))
            second = pool.submit(second_refresh)
            assert waiting.wait(5)
            with pytest.raises(TimeoutError):
                second.result(timeout=0.1)
        finally:
            resume.set()
        first.result(timeout=5)
        second.result(timeout=5)
        assert sorted(r["id"] for r in _rows(target)) == ["first", "second"]
        assert b"private-" not in target.read_bytes()


def test_openclaw_jsonl_preserves_unicode_line_separators_and_skips_bad_lines(tmp_path):
    event = _event("u2028")
    event["message"]["content"] = [{"type": "text", "text": "line1\u2028line2\u2029end"}]
    raw_line = json.dumps(event, ensure_ascii=False)
    assert "\u2028" in raw_line and "\u2029" in raw_line

    source = tmp_path / "cold-u2028.jsonl.zst"
    source.write_bytes(_compress(f"{raw_line}\n{{broken-json-line\n"))
    local = tmp_path / "local.jsonl"
    remote = tmp_path / "remote.jsonl"
    _build_openclaw_projection_file(source, local)
    namespace = {"__name__": "projection_helper_test"}
    exec(compile(_remote_helper_source(), "<remote>", "exec"), namespace)
    namespace["_build_openclaw_projection_file"](source, remote)
    assert local.read_bytes() == remote.read_bytes()
    rows = [json.loads(line) for line in local.read_text(encoding="utf-8").splitlines() if line]
    assert [row["id"] for row in rows] == ["u2028"]

    db_path = tmp_path / "live.sqlite"
    target = tmp_path / "cache" / "openclaw-agent.sqlite"
    with _database(db_path) as connection:
        connection.execute(
            "INSERT INTO session_transcript_cold_archives VALUES(?,?)",
            ("session-a", _compress(f"{raw_line}\n{{broken-json-line\n")),
        )
        connection.commit()
    openclaw_prepare_sqlite(db_path, target)
    assert [row["id"] for row in _rows(target)] == ["u2028"]

