from __future__ import annotations

import gzip
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

from agent_session_vault.config import load_config
from agent_session_vault.projection import (
    CODEX_PROJECTION_VERSION,
    _remote_helper_source,
    build_codex_projection_file,
    fleet_projection_request,
    import_machine_projection,
    local_home_projection_root,
    refresh_local_home_projection,
)


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _codex_fixture() -> list[dict]:
    return [
        {
            "timestamp": "2026-07-14T00:00:00Z",
            "type": "session_meta",
            "payload": {
                "id": "session-1",
                "forked_from_id": "parent-1",
                "source": {"subagent": {"thread_spawn": {"parent_thread_id": "parent-1"}}},
                "cwd": "/workspace/project",
                "private": "drop-private",
            },
        },
        {
            "timestamp": "2026-07-14T00:00:01Z",
            "type": "turn_context",
            "payload": {"turn_id": "turn-1", "model_info": {"slug": "gpt-5.4"}, "private": "drop-turn"},
        },
        {
            "timestamp": "2026-07-14T00:00:02Z",
            "type": "event_msg",
            "payload": {"type": "user_message", "message": "drop-user-body"},
        },
        {
            "timestamp": "2026-07-14T00:00:03Z",
            "type": "event_msg",
            "payload": {"type": "token_count", "turn_id": "turn-1", "info": {"total_token_usage": {"input_tokens": 10}}},
        },
        {
            "timestamp": "2026-07-14T00:00:04Z",
            "type": "response_item",
            "payload": {"content": "drop-response-content"},
        },
        {
            "timestamp": "2026-07-14T00:00:05Z",
            "type": "turn.completed",
            "model": "gpt-5.4",
            "usage": {"input_tokens": 10, "output_tokens": 2},
        },
        {
            "type": "token_usage_record",
            "payload": {
                "thread_id": "session-1", "turn_id": "turn-1", "response_id": "resp-1",
                "usage": {"input_tokens": 10, "cached_input_tokens": 4, "output_tokens": 2, "private": "drop-usage"},
                "service_tier": "priority",
            },
        },
        {
            "type": "world_state",
            "payload": {"state": {"model": "gpt-5.4", "private": "drop-state"}},
        },
        {
            "type": "event_msg",
            "payload": {
                "type": "thread_settings_applied",
                "thread_settings": {"service_tier": "priority", "private": "drop-settings"},
            },
        },
    ]


def test_codex_projection_preserves_order_and_tokscale_fields(tmp_path: Path) -> None:
    source = tmp_path / "source.jsonl"
    destination = tmp_path / "projected.jsonl"
    fixture = _codex_fixture()
    _write(source, "\n".join(json.dumps(item) for item in fixture) + "\n")

    result = build_codex_projection_file(source, destination)
    projected = [json.loads(line) for line in destination.read_text(encoding="utf-8").splitlines()]

    assert [item["type"] for item in projected] == [item["type"] for item in fixture]
    assert projected[0]["payload"]["forked_from_id"] == "parent-1"
    assert projected[1]["payload"]["model_info"] == {"slug": "gpt-5.4"}
    assert projected[2]["payload"]["message"] == "user"
    assert projected[3]["payload"]["turn_id"] == "turn-1"
    assert projected[5]["usage"] == fixture[5]["usage"]
    assert projected[6]["payload"] == {
        "thread_id": "session-1", "turn_id": "turn-1", "response_id": "resp-1",
        "usage": {"input_tokens": 10, "cached_input_tokens": 4, "output_tokens": 2},
        "service_tier": "priority",
    }
    assert projected[7]["payload"]["state"] == {"model": "gpt-5.4"}
    assert projected[8]["payload"]["thread_settings"] == {"service_tier": "priority"}
    assert result["token_events"] == 1
    assert "drop-" not in destination.read_text(encoding="utf-8")


def test_remote_codex_projector_matches_local_bytes(tmp_path: Path) -> None:
    source = tmp_path / "source.jsonl"
    local_destination = tmp_path / "local.jsonl"
    remote_destination = tmp_path / "remote.jsonl"
    _write(source, "\n".join(json.dumps(item) for item in _codex_fixture()) + "\n")
    build_codex_projection_file(source, local_destination)

    namespace = {"__name__": "projection_helper_test"}
    exec(compile(_remote_helper_source(), "<remote-projection-helper>", "exec"), namespace)
    remote_result = namespace["_build_codex_projection_file"](source, remote_destination)

    assert remote_destination.read_bytes() == local_destination.read_bytes()
    assert remote_result["token_events"] == 1


def test_codex_projector_reads_gzip_and_zstd_sessions(tmp_path: Path) -> None:
    if shutil.which("zstd") is None:
        raise AssertionError("zstd is required by the projection runtime")
    content = "\n".join(json.dumps(item) for item in _codex_fixture()) + "\n"
    gzip_path = tmp_path / "gzip.jsonl.gz"
    gzip_path.write_bytes(gzip.compress(content.encode("utf-8")))
    zstd_path = tmp_path / "zstd.jsonl.zst"
    zstd_path.write_bytes(
        subprocess.run(["zstd", "-q", "-c"], input=content.encode(), capture_output=True, check=True).stdout
    )
    outputs = []
    for source in (gzip_path, zstd_path):
        destination = tmp_path / f"{source.name}.jsonl"
        build_codex_projection_file(source, destination)
        outputs.append(destination.read_bytes())

    assert outputs[0] == outputs[1]
    assert b"drop-" not in outputs[0]


def test_whole_projection_import_hardlinks_raw_files_and_cleans_extract(tmp_path: Path) -> None:
    source_home = tmp_path / "source-home"
    config = load_config(_config(tmp_path, tmp_path / "target-home"))
    for name, compressor in (
        ("session-a.jsonl.gz", gzip.compress),
        (
            "session-b.jsonl.zst",
            lambda data: subprocess.run(
                ["zstd", "-q", "-c"], input=data, capture_output=True, check=True
            ).stdout,
        ),
    ):
        source = source_home / ".codex" / "sessions" / name
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_bytes(compressor(b'{"type":"event_msg","payload":{"type":"token_count","total":1}}\n'))
    script, _ = fleet_projection_request("node-a", snapshot_id="compressed-001")
    run = subprocess.run(
        [sys.executable, "-"],
        input=script,
        text=True,
        capture_output=True,
        check=True,
        env={**os.environ, "HOME": str(source_home)},
    )
    payload = json.loads(run.stdout)
    imported = import_machine_projection(config, "node-a", Path(payload["bundle_dir"]))

    assert imported.mode == "projection_full"
    projected = sorted((config.paths.import_root / "node-a" / ".raw" / "codex").rglob("*.jsonl"))
    assert [path.name for path in projected] == ["session-a.jsonl", "session-b.jsonl"]
    assert all(not path.name.endswith((".gz", ".zst")) for path in projected)
    assert not list((config.paths.import_root / "node-a").glob(".extract-*"))


def _config(tmp_path: Path, home: Path) -> Path:
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        f"""
[paths]
home = "{home}"
import_root = "{tmp_path / 'imports'}"
projection_home = "{tmp_path / 'projection-home'}"
local_workspace_extras = "{tmp_path / 'extras'}"
stable_root = "{tmp_path / 'stable'}"
""".strip()
        + "\n",
        encoding="utf-8",
    )
    return config_path


def _write_zcode_db(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as connection:
        connection.execute(
            """
            CREATE TABLE model_usage (
                id TEXT PRIMARY KEY,
                session_id TEXT,
                model_id TEXT,
                started_at INTEGER,
                input_tokens INTEGER,
                output_tokens INTEGER,
                reasoning_tokens INTEGER,
                cache_read_input_tokens INTEGER,
                cache_creation_input_tokens INTEGER,
                computed_total_tokens INTEGER
            )
            """
        )
        connection.execute(
            "INSERT INTO model_usage VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("usage-1", "session-z", "GLM-5.2", 1781482056564, 100, 20, 5, 40, 10, 120),
        )


def test_refresh_local_home_projection_is_incremental_and_slim(tmp_path: Path) -> None:
    home = tmp_path / "home"
    codex_session = home / ".codex" / "sessions" / "local.jsonl"
    _write(codex_session, "\n".join(json.dumps(item) for item in _codex_fixture()) + "\n")
    _write(home / ".gemini" / "tmp" / "project" / "chats" / "chat.json", '{"sessionId":"g-1"}\n')
    _write(home / ".gemini" / "tmp" / "project" / "cache.json", '{"ignored":true}\n')
    _write(
        home / ".openclaw" / "agents" / "agent" / "sessions" / "session.jsonl",
        json.dumps(
            {
                "type": "message",
                "message": {
                    "content": [{"type": "text", "text": "drop-this"}],
                    "usage": {"input": 10, "output": 2},
                },
            }
        )
        + "\n",
    )
    _write(home / ".config" / "tokscale" / "credentials.json", '{"token":"test"}\n')
    _write_zcode_db(home / ".zcode" / "cli" / "db" / "db.sqlite")
    config = load_config(_config(tmp_path, home))
    _write(
        local_home_projection_root(config)
        / ".source-cache"
        / "tokscale"
        / "antigravity-cache"
        / "sessions"
        / "session.jsonl",
        '{"type":"usage","sessionId":"a-1","timestamp":1781482056564,"input":10,"output":2}\n',
    )

    first = refresh_local_home_projection(config)
    second = refresh_local_home_projection(config)

    with sqlite3.connect(home / ".zcode" / "cli" / "db" / "db.sqlite") as connection:
        connection.execute("DELETE FROM model_usage WHERE id = ?", ("usage-1",))
        connection.execute(
            "INSERT INTO model_usage VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("usage-2", "session-new", "GLM-5.2", 1781568456564, 200, 30, 0, 50, 0, 230),
        )
    third = refresh_local_home_projection(config)

    assert first.files_seen == 5
    assert first.files_written == 5
    assert set(first.clients) == {"codex", "gemini", "openclaw", "antigravity", "zcode"}
    assert first.client_statuses["antigravity"] == "cached"
    assert first.client_statuses["zcode"] == "projected"
    assert second.files_written == 0
    assert second.files_skipped == 5
    assert third.files_written == 1
    assert json.loads(first.state_path.read_text(encoding="utf-8"))["projector_version"] == CODEX_PROJECTION_VERSION
    assert (first.projection_home / ".config" / "tokscale" / "credentials.json").is_symlink()

    projected_root = local_home_projection_root(config) / ".raw"
    projected_codex = next((projected_root / "codex").rglob("local.jsonl"))
    projected_openclaw = next((projected_root / "openclaw").rglob("session.jsonl"))
    projected_zcode = next((projected_root / "zcode").rglob("model-usage.jsonl"))
    assert "drop-" not in projected_codex.read_text(encoding="utf-8")
    assert "drop-this" not in projected_openclaw.read_text(encoding="utf-8")
    zcode_rows = [json.loads(line) for line in projected_zcode.read_text(encoding="utf-8").splitlines()]
    assert {row["usageId"] for row in zcode_rows} == {"usage-1", "usage-2"}
    original_zcode_row = next(row for row in zcode_rows if row["usageId"] == "usage-1")
    assert original_zcode_row["sessionId"] == "session-z"
    assert original_zcode_row["usage"]["cache_read"] == 40
    assert all("content" not in row for row in zcode_rows)
    assert not list((projected_root / "gemini").rglob("cache.json"))


def test_refresh_local_home_projection_keeps_antigravity_cache_when_sync_is_unavailable(tmp_path: Path) -> None:
    home = tmp_path / "home"
    config = load_config(_config(tmp_path, home))
    cached_session = (
        local_home_projection_root(config)
        / ".source-cache"
        / "tokscale"
        / "antigravity-cache"
        / "sessions"
        / "session.jsonl"
    )
    _write(cached_session, '{"type":"usage","sessionId":"a-1","input":10,"output":2}\n')

    result = refresh_local_home_projection(
        config,
        client_statuses={"antigravity": "skipped_unavailable"},
    )

    assert result.client_statuses["antigravity"] == "skipped_unavailable"
    projected = next((local_home_projection_root(config) / ".raw" / "antigravity").rglob("session.jsonl"))
    assert projected.read_text(encoding="utf-8") == cached_session.read_text(encoding="utf-8")


def test_fleet_projection_request_exports_delta_and_imports_it(tmp_path: Path) -> None:
    source_home = tmp_path / "source-home"
    source_file = source_home / ".codex" / "sessions" / "one.jsonl"
    _write(source_file, '{"type":"event_msg","payload":{"type":"token_count","total":1}}\n')
    _write_zcode_db(source_home / ".zcode" / "cli" / "db" / "db.sqlite")
    config = load_config(_config(tmp_path, tmp_path / "target-home"))

    first_script, _ = fleet_projection_request("node-a", snapshot_id="node-a-001")
    first_run = subprocess.run(
        [sys.executable, "-"],
        input=first_script,
        text=True,
        capture_output=True,
        check=True,
        env={**os.environ, "HOME": str(source_home)},
    )
    first_payload = json.loads(first_run.stdout)
    first = import_machine_projection(config, "node-a", Path(first_payload["bundle_dir"]))

    assert first.mode == "projection_full"
    assert first.state_status == "rebuilt"
    assert (config.paths.import_root / "node-a" / ".raw" / "codex").is_dir()
    assert next((config.paths.import_root / "node-a" / ".raw" / "zcode").rglob("model-usage.jsonl"))

    _write(source_file, '{"type":"event_msg","payload":{"type":"token_count","total":22}}\n')
    second_script, _ = fleet_projection_request(
        "node-a",
        snapshot_id="node-a-002",
        base_snapshot_id=first.snapshot_id,
    )
    second_run = subprocess.run(
        [sys.executable, "-"],
        input=second_script,
        text=True,
        capture_output=True,
        check=True,
        env={**os.environ, "HOME": str(source_home)},
    )
    second_payload = json.loads(second_run.stdout)
    second = import_machine_projection(config, "node-a", Path(second_payload["bundle_dir"]))

    assert second.mode == "projection_delta"
    assert second.base_snapshot_id == first.snapshot_id
    assert second.state_status == "incremental"



def test_projection_checkpoints_sqlite_wal_antigravity_and_extra_clients(tmp_path: Path) -> None:
    home = tmp_path / "home"
    ag_dir = home / ".gemini" / "antigravity" / "conversations"
    ag_cli_dir = home / ".gemini" / "antigravity-cli" / "conversations"
    ag_dir.mkdir(parents=True)
    ag_cli_dir.mkdir(parents=True)

    db_path = ag_dir / "conv-1.db"
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE turns (id INTEGER PRIMARY KEY, tokens INTEGER)")
    conn.execute("INSERT INTO turns VALUES (1, 500)")
    conn.commit()

    cli_db = ag_cli_dir / "cli-1.db"
    with sqlite3.connect(cli_db) as c2:
        c2.execute("CREATE TABLE turns (id INTEGER PRIMARY KEY, tokens INTEGER)")
        c2.execute("INSERT INTO turns VALUES (1, 120)")

    _write(home / ".claude" / "projects" / "proj-a" / "s1.jsonl", '{"usage":{"input_tokens":10}}\n')
    _write(home / ".dsh" / "sessions" / "sess-1" / "session.v4.jsonl", '{"usage":{"total":42}}\n')
    _write(home / ".grok" / "sessions" / "proj" / "prompt_history.jsonl", '{"tokens":7}\n')

    config = load_config(_config(tmp_path, home))
    first = refresh_local_home_projection(config)

    # Append a new WAL frame while keeping conv-1.db open in WAL mode without checkpointing
    conn.execute("INSERT INTO turns VALUES (2, 900)")
    conn.commit()
    second = refresh_local_home_projection(config)
    conn.close()

    assert {"antigravity-extension", "antigravity-cli", "claude", "dsh", "grok"}.issubset(set(first.clients))
    assert second.files_written >= 1

    projected_ag_db = next((local_home_projection_root(config) / ".raw" / "antigravity-extension").rglob("conv-1.db"))
    with sqlite3.connect(projected_ag_db.as_uri() + "?mode=ro", uri=True) as verify_conn:
        journal_mode = verify_conn.execute("PRAGMA journal_mode").fetchone()[0]
        rows = verify_conn.execute("SELECT SUM(tokens) FROM turns").fetchone()
    assert journal_mode == "delete"
    assert rows[0] == 1400
    assert projected_ag_db.read_bytes()[18:20] == b"\x01\x01"
    assert not projected_ag_db.with_name("conv-1.db-wal").exists()
    assert not projected_ag_db.with_name("conv-1.db-shm").exists()


def test_remote_helper_retries_transient_sqlite_source_change(tmp_path: Path) -> None:
    from agent_session_vault.projection import _remote_helper_source

    source_home = tmp_path / "source-home"
    ag_dir = source_home / ".gemini" / "antigravity-cli" / "conversations"
    ag_dir.mkdir(parents=True)
    db_path = ag_dir / "conv-retry.db"
    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("CREATE TABLE turns (id INTEGER PRIMARY KEY, tokens INTEGER)")
        conn.execute("INSERT INTO turns VALUES (1, 100)")

    ns: dict[str, object] = {}
    exec(_remote_helper_source(), ns)
    orig_copy = ns["_copy_sqlite_or_file"]
    calls = {"n": 0}

    def flaky_copy(src: Path, dst: Path) -> dict[str, int]:
        calls["n"] += 1
        res = orig_copy(src, dst)
        if calls["n"] == 1:
            with sqlite3.connect(src) as wconn:
                wconn.execute("INSERT INTO turns VALUES (2, 200)")
        return res

    ns["_copy_sqlite_or_file"] = flaky_copy
    blob_root = tmp_path / "blobs"
    result = ns["_project_to_blob"](
        {"client": "antigravity-cli", "source_path": db_path, "destination": "antigravity-cli/root/conv-retry.db"},
        blob_root,
    )
    assert calls["n"] == 2
    assert result["sha256"]
    blob_path = blob_root / str(result["sha256"])
    assert blob_path.read_bytes()[18:20] == b"\x01\x01"


def test_copy_sqlite_wal_failure_does_not_fallback_or_advance_watermark(tmp_path: Path, monkeypatch) -> None:
    import pytest
    import agent_session_vault.projection as proj_mod

    home = tmp_path / "home"
    ag_dir = home / ".gemini" / "antigravity-cli" / "conversations"
    ag_dir.mkdir(parents=True)
    db_path = ag_dir / "conv-wal.db"
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE turns (id INTEGER PRIMARY KEY, tokens INTEGER)")
    conn.execute("INSERT INTO turns VALUES (1, 100)")
    conn.commit()
    conn.execute("INSERT INTO turns VALUES (2, 250)")
    conn.commit()
    assert Path(f"{db_path}-wal").is_file() and Path(f"{db_path}-wal").stat().st_size > 0

    codex_file = home / ".codex" / "sessions" / "ok.jsonl"
    _write(codex_file, '{"type":"event_msg","payload":{"type":"token_count","total":1}}\n')
    config = load_config(_config(tmp_path, home))

    orig_connect = sqlite3.connect
    fail_backup = {"active": True}

    class FailingConn:
        def __init__(self, real):
            self._real = real

        def backup(self, target):
            if fail_backup["active"]:
                raise sqlite3.OperationalError("database is locked")
            return self._real.backup(target)

        def __getattr__(self, name):
            return getattr(self._real, name)

    def patched_connect(database, *args, **kwargs):
        real = orig_connect(database, *args, **kwargs)
        if isinstance(database, str) and "conv-wal.db" in database and "mode=ro" in database:
            return FailingConn(real)
        return real

    monkeypatch.setattr(proj_mod.sqlite3, "connect", patched_connect)

    # Direct call cleans partial destination & sidecars and raises instead of copy2 fallback.
    direct_dst = tmp_path / "direct.db"
    direct_dst.write_bytes(b"stale")
    Path(f"{direct_dst}-wal").write_bytes(b"stale-wal")
    with pytest.raises(sqlite3.OperationalError, match="locked"):
        proj_mod._copy_sqlite_or_file(db_path, direct_dst)
    assert not direct_dst.exists()
    assert not Path(f"{direct_dst}-wal").exists()

    # Local refresh projects unrelated codex file, skips advancing failed DB watermark, then raises.
    with pytest.raises(sqlite3.OperationalError, match="locked"):
        refresh_local_home_projection(config)

    state_path = local_home_projection_root(config) / ".local-home-projection-state.json"
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state["status"] == "partial"
    assert str(codex_file.resolve()) in state["files"]
    assert str(db_path.resolve()) not in state["files"]
    assert not list((local_home_projection_root(config) / ".raw").rglob("conv-wal.db"))

    # Recovery: next refresh retries the WAL DB, captures all WAL frames, and marks state valid.
    fail_backup["active"] = False
    recovered = refresh_local_home_projection(config)
    conn.close()
    assert recovered.files_skipped == 1
    assert recovered.files_written == 1
    state_after = json.loads(state_path.read_text(encoding="utf-8"))
    assert state_after["status"] == "valid"
    assert str(db_path.resolve()) in state_after["files"]
    projected_db = next((local_home_projection_root(config) / ".raw").rglob("conv-wal.db"))
    with orig_connect(projected_db.as_uri() + "?mode=ro", uri=True) as verify_conn:
        assert verify_conn.execute("SELECT SUM(tokens) FROM turns").fetchone()[0] == 350


def test_remote_helper_retries_sqlite_error_and_fails_loudly(tmp_path: Path) -> None:
    import pytest

    source_home = tmp_path / "source-home"
    ag_dir = source_home / ".gemini" / "antigravity-cli" / "conversations"
    ag_dir.mkdir(parents=True)
    db_path = ag_dir / "conv-err.db"
    with sqlite3.connect(db_path) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("CREATE TABLE turns (id INTEGER PRIMARY KEY, tokens INTEGER)")
        conn.execute("INSERT INTO turns VALUES (1, 100)")

    ns: dict[str, object] = {}
    exec(_remote_helper_source(), ns)
    orig_copy = ns["_copy_sqlite_or_file"]
    attempts = {"n": 0}

    def transient_fail(src: Path, dst: Path) -> dict[str, int]:
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise sqlite3.OperationalError("transient busy")
        return orig_copy(src, dst)

    ns["_copy_sqlite_or_file"] = transient_fail
    res = ns["_project_to_blob"](
        {"client": "antigravity-cli", "source_path": db_path, "destination": "antigravity-cli/root/conv-err.db"},
        tmp_path / "blobs",
    )
    assert attempts["n"] == 2
    assert res["sha256"]

    def always_fail(src: Path, dst: Path) -> dict[str, int]:
        attempts["n"] += 1
        raise sqlite3.OperationalError("persistent lock")

    ns["_copy_sqlite_or_file"] = always_fail
    attempts["n"] = 0
    with pytest.raises(sqlite3.OperationalError, match="persistent lock"):
        ns["_project_to_blob"](
            {"client": "antigravity-cli", "source_path": db_path, "destination": "antigravity-cli/root/conv-err.db"},
            tmp_path / "blobs",
        )
    assert attempts["n"] == 3
