from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta
import errno
from pathlib import Path
import shutil
import sqlite3
import subprocess

import pytest

import agent_session_vault.archive_ops as archive_ops
import agent_session_vault.archive_restore as archive_restore
import agent_session_vault.archive_sources as archive_sources
from agent_session_vault.archive_ops import archive_cycle, build_snapshot, init_backend, publish_snapshot, verify_snapshot
from agent_session_vault.archive_prune import apply_prune_plan, build_prune_plan, load_prune_plan, write_prune_plan
from agent_session_vault.archive_restore import build_restore_plan, pull_archive, restore_plan
from agent_session_vault.archive_sources import scan_codex_sources
from agent_session_vault.archive_catalog import query_catalog
from agent_session_vault.cli import main
from agent_session_vault.config import load_config
from agent_session_vault.opl_paths import resolve_active_config_dir
from agent_session_vault.stable import mirror_stable_layer


def _config(tmp_path: Path) -> tuple[Path, Path, Path]:
    home = tmp_path / "home"
    source = home / ".codex"
    backend = tmp_path / "nas"
    staging = tmp_path / "staging"
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        f"""
[paths]
home = "{home}"
workspace_root = "{tmp_path / 'workspace'}"
import_root = "{tmp_path / 'imports'}"
projection_home = "{tmp_path / 'projection-home'}"
local_workspace_extras = "{tmp_path / 'extras'}"
stable_root = "{tmp_path / 'stable'}"

[archive]
root = "{backend}"
staging_root = "{staging}"
machine_id_path = "{tmp_path / 'machine-id'}"
source_paths = ["{source}"]
""".strip()
        + "\n",
        encoding="utf-8",
    )
    (source / "sessions" / "2026" / "08" / "19").mkdir(parents=True)
    (source / "archived_sessions").mkdir(parents=True)
    return config_path, source, backend


def _write_session(path: Path, session_id: str, message: str) -> None:
    path.write_text(
        "\n".join(
            [
                json.dumps({"type": "session_meta", "payload": {"id": session_id}}),
                json.dumps({"type": "event_msg", "timestamp": "2026-08-19T01:02:03Z", "payload": {"type": "user_message", "message": message}}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )


def _write_zstd_session(path: Path, session_id: str, message: str) -> None:
    zstd = shutil.which("zstd")
    if zstd is None:
        pytest.skip("zstd executable is unavailable")
    plain = path.with_suffix("")
    _write_session(plain, session_id, message)
    completed = subprocess.run(
        [zstd, "--quiet", "--stdout", "--", str(plain)],
        check=True,
        stdout=subprocess.PIPE,
    )
    path.write_bytes(completed.stdout)
    plain.unlink()


def _prepare_projection_and_stable(config, source_path: Path) -> Path:
    destination = (
        config.paths.import_root
        / "local-home"
        / ".raw"
        / "codex"
        / "archived_sessions"
        / "home-test"
        / source_path.name
    )
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text('{"type":"event_msg","payload":{"type":"token_count","total":42}}\n', encoding="utf-8")
    state_path = config.paths.import_root / "local-home" / ".local-home-projection-state.json"
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(
        json.dumps(
            {
                "status": "valid",
                "files": {
                    str(source_path.resolve()): {
                        "destination": str(destination),
                    }
                },
            }
        )
        + "\n",
        encoding="utf-8",
    )
    assert mirror_stable_layer(config).status == "verified"
    return destination


def _preview(_config) -> dict[str, object]:
    return {
        "package": "tokscale@4.13.0",
        "clients": ["codex", "gemini", "openclaw"],
        "client_args": ["-c", "codex,gemini,openclaw"],
        "statistics": {"total_tokens": 42},
    }


def _current_machine_id(config) -> str:
    return scan_codex_sources(config).machine_id


def _archive_source_paths(config_path: Path, *entries: str) -> None:
    sources = ", ".join(entries)
    lines = [
        f"source_paths = [{sources}]" if line.startswith("source_paths =") else line
        for line in config_path.read_text().splitlines()
    ]
    config_path.write_text("\n".join(lines) + "\n")


def _antigravity_session(
    root: Path, session_id: str, timestamp: datetime, *, suffix: str = ".pb"
) -> tuple[Path, Path, Path]:
    conversation = root / "conversations" / f"{session_id}{suffix}"
    transcript = root / "brain" / session_id / ".system_generated/logs/transcript.jsonl"
    artifact = root / "brain" / session_id / "nested/artifact.md"
    for path in (conversation, transcript, artifact):
        path.parent.mkdir(parents=True, exist_ok=True)
    conversation.write_bytes(b"\x00\xffbinary conversation\n")
    transcript.write_text(json.dumps({"created_at": timestamp.isoformat()}) + "\n")
    artifact.write_text("artifact")
    for path in (conversation, transcript, artifact, root / "brain" / session_id):
        os.utime(path, (timestamp.timestamp(), timestamp.timestamp()))
    return conversation, transcript, artifact


@pytest.mark.parametrize(
    "backend",
    ["fake", pytest.param("restic", marks=[
        pytest.mark.restic_integration,
        pytest.mark.skipif(shutil.which("restic") is None, reason="restic executable is unavailable"),
    ])],
)
def test_multiclient_archive_catalog_and_staging_restore(tmp_path: Path, capsys, backend: str) -> None:
    config_path, codex, _ = _config(tmp_path)
    home = codex.parent
    old = datetime(2026, 8, 1, tzinfo=UTC)
    end = old + timedelta(days=1)
    entries = [json.dumps(str(codex))]
    expected = {}
    for family in ("antigravity", "antigravity-cli", "antigravity-ide"):
        root = home / ".gemini" / family
        entries.append(f'{{path = "{root}", kind = "antigravity_root"}}')
        conversation, transcript, artifact = _antigravity_session(root, family, old)
        for suffix in (".db", ".db-wal", ".db-shm"):
            sidecar = conversation.with_suffix(suffix)
            sidecar.write_bytes(suffix.encode())
            expected[sidecar.relative_to(home)] = sidecar.read_bytes()
        if family == "antigravity-cli":
            transcript = transcript.rename(transcript.with_name("transcript_full.jsonl"))
        transcript.write_text(transcript.read_text() + "x" * (70 * 1024) + "\n"
                              + json.dumps({"created_at": end.isoformat()}) + "\nbroken last line\n")
        tempmedia = root / "brain/tempmediaStorage"
        tempmedia.mkdir()
        (tempmedia / "ignored.png").write_bytes(b"excluded")
        (artifact.parent / "linked.md").symlink_to(artifact)
        (root / "conversations/linked.pb").symlink_to(conversation)
        (root / "conversations/ignored.txt").write_text("excluded")
        for path in (conversation, transcript, artifact):
            expected[path.relative_to(home)] = path.read_bytes()
    claude = home / ".claude/projects"
    claude.mkdir(parents=True)
    (claude / "claude-one.jsonl").write_text(json.dumps({"timestamp": old.isoformat()}) + "\n"
                                           + json.dumps({"timestamp": end.isoformat()}) + "\n")
    (claude / "opaque.jsonl").write_text("malformed JSON\n")
    os.utime(claude / "opaque.jsonl", (old.timestamp(), old.timestamp()))
    (claude / "symlink.jsonl").symlink_to(claude / "claude-one.jsonl")
    entries.append(f'{{path = "{claude}", kind = "claude_code"}}')
    for name in ("claude-one.jsonl", "opaque.jsonl"):
        expected[(claude / name).relative_to(home)] = (claude / name).read_bytes()
    codex_file = codex / "archived_sessions/codex-one.jsonl"
    _write_session(codex_file, "codex-one", "retained")
    expected[codex_file.relative_to(home)] = codex_file.read_bytes()
    _archive_source_paths(config_path, *entries)
    config = load_config(config_path)
    init_backend(config)

    cycle = archive_cycle(config, due_only=False, deep=True)
    assert cycle.status == "verified", cycle
    assert len(cycle.verifications) == 5 and all(row["deep"] for row in cycle.verifications)
    assert cycle.staging_cleanup == "removed"
    antigravity = query_catalog(config, client="antigravity")
    assert len(antigravity) == 18
    assert {row.session_id for row in antigravity} == {"antigravity", "antigravity-cli", "antigravity-ide"}
    assert {(row.start_at, row.end_at, row.parse_status) for row in antigravity} == {
        (old.isoformat(), end.isoformat(), "antigravity")
    }
    assert len(query_catalog(config)) == 1
    assert {Path(row.path) for row in query_catalog(config, client="all")} == set(expected)
    claude_records = {row.session_id: row for row in query_catalog(config, client="claude")}
    assert claude_records["claude-one"].end_at == end.isoformat()
    assert claude_records["opaque"].start_at == old.isoformat()
    assert claude_records["opaque"].parse_status == "opaque"
    destination, plan_path = tmp_path / "restored", tmp_path / "restore-plan.json"
    args = ["--config", str(config_path), "archive"]
    assert main([*args, "plan-restore", "--destination", str(destination), "--client", "all",
                 "--plan-path", str(plan_path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["mode"] == "staging"
    assert main([*args, "restore", "--plan", str(plan_path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["restored_files"] == len(expected)
    assert {path.relative_to(destination): path.read_bytes() for path in destination.rglob("*")
            if path.is_file()} == expected


def test_antigravity_capture_links_only_static_non_sqlite_members(tmp_path: Path, monkeypatch) -> None:
    config_path, _, _ = _config(tmp_path)
    root = tmp_path / "custom-source"
    _archive_source_paths(config_path, f'{{path = "{root}", kind = "antigravity_root", label = "custom"}}')
    config = load_config(config_path)
    old = datetime(2026, 8, 1, tzinfo=UTC)
    conversation, transcript, artifact = _antigravity_session(root, "one", old)
    sqlite, _, _ = _antigravity_session(root, "two", old, suffix=".db-wal")
    os.utime(artifact, None)
    original_link = os.link

    def link(source, destination, **kwargs):
        if source == transcript:
            raise OSError(errno.EXDEV, "cross-device link")
        return original_link(source, destination, **kwargs)

    init_backend(config)
    monkeypatch.setattr(os, "link", link)
    built = build_snapshot(config)
    manifest = built.manifests[0]
    assert manifest.source.relative_root == "antigravity/custom"
    payload = built.staging_root / manifest.source.source_id / "payload"
    for path in (conversation, transcript, artifact, sqlite):
        staged = payload / path.relative_to(root)
        assert staged.read_bytes() == path.read_bytes()
        assert staged.samefile(path) == (path == conversation)
    conversation.write_bytes(b"changed while staged")
    with pytest.raises(ValueError, match="staged file checksum mismatch"):
        publish_snapshot(config, built.staging_root)
    assert not query_catalog(config, client="antigravity")


def test_antigravity_prune_admits_only_complete_cold_sessions(tmp_path: Path, monkeypatch) -> None:
    config_path, codex, _ = _config(tmp_path)
    root = codex.parent / ".gemini/antigravity"
    claude = codex.parent / ".claude/projects"
    files = tmp_path / "support"
    _archive_source_paths(
        config_path,
        f'{{path = "{root}", kind = "antigravity_root", cold_age_days = 10}}',
        f'{{path = "{claude}", kind = "claude_code"}}',
        f'{{path = "{files}", kind = "file_tree"}}',
    )
    config = load_config(config_path)
    now = datetime(2026, 9, 20, tzinfo=UTC)
    cold = now - timedelta(days=20)
    hot = now - timedelta(days=2)
    sessions = {
        session_id: _antigravity_session(root, session_id, cold, suffix=".db")
        for session_id in ("eligible", "file-hot", "event-hot", "brain-hot", "hardlink", "symlink", "uncovered", "unstable")
    }
    wal = root / "conversations/eligible.db-wal"
    wal.write_bytes(b"wal")
    os.utime(wal, (cold.timestamp(), cold.timestamp()))
    os.utime(sessions["file-hot"][2], (hot.timestamp(), hot.timestamp()))
    hot_transcript = sessions["event-hot"][1]
    hot_transcript.write_text(json.dumps({"created_at": hot.isoformat()}) + "\n")
    os.utime(hot_transcript, (cold.timestamp(), cold.timestamp()))
    os.utime(root / "brain/brain-hot", (hot.timestamp(), hot.timestamp()))
    os.link(sessions["hardlink"][2], tmp_path / "external-link")
    (root / "brain/symlink/nested/linked").symlink_to(sessions["eligible"][2])
    standalone = root / "brain/standalone.md"
    standalone.write_text("keep without a session id")
    tempmedia = root / "brain/tempmediaStorage"
    tempmedia.mkdir()
    (tempmedia / "keep.png").write_bytes(b"not archived")
    claude.mkdir(parents=True)
    (claude / "claude-session.jsonl").write_text("{}\n")
    files.mkdir()
    (files / "record.bin").write_bytes(b"support")
    init_backend(config)
    assert archive_cycle(config, due_only=False, deep=True).status == "verified"
    assert any(row.path.endswith("/brain/standalone.md") and row.parse_status == "opaque"
               for row in query_catalog(config, client="antigravity"))
    uncovered = sessions["uncovered"][2]
    uncovered.write_text("changed after publishing")
    os.utime(uncovered, (cold.timestamp(), cold.timestamp()))
    config.paths.import_root.mkdir()
    assert mirror_stable_layer(config).status == "verified"

    unstable = sessions["unstable"][2]
    original_hash = archive_sources._sha256_file

    def hash_while_writer_active(path):
        digest = original_hash(path)
        if path == unstable:
            modified = path.stat().st_mtime + 1
            os.utime(path, (modified, modified))
        return digest

    monkeypatch.setattr(archive_sources, "_sha256_file", hash_while_writer_active)
    preview_calls = []

    def preview(config):
        preview_calls.append(wal.exists())
        return _preview(config)

    with monkeypatch.context() as patch:
        def fail_deep_check(backend, snapshot_dir, *, deep, run_repo_check=True):
            assert deep
            return {"status": "failed"}

        patch.setattr(archive_ops.ResticArchiveBackend, "verify_snapshot", fail_deep_check)
        with pytest.raises(ValueError, match="latest archive snapshot is not deeply verified"):
            build_prune_plan(config, now=now, preview_runner=preview)

    plan = build_prune_plan(config, now=now, preview_runner=preview)
    assert {entry.session_id for entry in plan.entries} == {"eligible"}
    assert all(entry.client == "antigravity" and entry.projection_path == "" for entry in plan.entries)
    assert {Path(entry.source_path) for entry in plan.entries} == {*sessions["eligible"], wal}
    assert plan.skipped["client_archive_only"] == 2
    assert plan.skipped["unstable"] == 3
    assert plan.skipped["snapshot_coverage_missing"] == 3
    plan_path = write_prune_plan(plan, tmp_path / "prune-plan.json")
    loaded = load_prune_plan(plan_path)
    assert loaded == plan

    new_member = root / "brain/eligible/nested/new.md"
    new_member.write_text("added after planning")
    with pytest.raises(ValueError, match="session membership changed"):
        apply_prune_plan(config, loaded, preview_runner=preview)
    assert all(Path(entry.source_path).exists() for entry in plan.entries)
    new_member.unlink()

    result = apply_prune_plan(config, loaded, preview_runner=preview)
    assert result["status"] == "verified"
    assert result["deleted_file_count"] == 4 and result["tokscale_preview"] == _preview(config)
    assert preview_calls == [True, True, True, False]
    assert json.loads(Path(result["receipt_path"]).read_text())["status"] == "verified"
    assert not (root / "brain/eligible").exists()
    assert (root / "brain").is_dir() and (root / "conversations").is_dir()
    assert standalone.is_file() and (tempmedia / "keep.png").is_file()
    assert not wal.exists() and not any(path.exists() for path in sessions.pop("eligible"))
    assert all(path.exists() for group in sessions.values() for path in group)


def test_antigravity_due_only_archives_uncovered_cold_files_before_cadence(tmp_path: Path, monkeypatch) -> None:
    config_path, codex, _ = _config(tmp_path)
    root = codex.parent / ".gemini/antigravity-cli"
    root.mkdir(parents=True)
    _archive_source_paths(config_path, f'{{path = "{root}", kind = "antigravity_root", cold_age_days = 3}}')
    config = load_config(config_path)
    init_backend(config)
    machine_id = _current_machine_id(config)
    assert not archive_ops._has_uncovered_archived_sessions(config, machine_id)
    now = datetime.now(UTC)
    _antigravity_session(root, "first", now)
    assert archive_ops._has_uncovered_archived_sessions(config, machine_id)
    assert archive_cycle(config, due_only=False, deep=True).status == "verified"

    _antigravity_session(root, "still-active", now)
    assert archive_cycle(config, due_only=True, deep=True).status == "not_due"
    cold = now - timedelta(days=5)
    cold_members = _antigravity_session(root, "new-cold", cold)
    assert archive_ops._has_uncovered_archived_sessions(config, machine_id)
    due = archive_cycle(config, due_only=True, deep=True)
    assert due.status == "verified", due
    assert len(query_catalog(config, client="antigravity", session_id="new-cold")) == len(cold_members)
    assert archive_cycle(config, due_only=True, deep=True).status == "not_due"

    original_verify = archive_ops.ResticArchiveBackend.verify_snapshot

    def fail_latest_check(backend, snapshot_dir, **kwargs):
        if snapshot_dir.name == due.snapshot_ids[0]:
            assert kwargs["deep"]
            return {"status": "failed"}
        return original_verify(backend, snapshot_dir, **kwargs)

    monkeypatch.setattr(archive_ops.ResticArchiveBackend, "verify_snapshot", fail_latest_check)
    assert archive_cycle(config, due_only=True, deep=True).status == "verified"


def test_explicit_file_tree_round_trip_is_separate_from_codex(tmp_path: Path, monkeypatch) -> None:
    config_path, source, _ = _config(tmp_path)
    config_path.write_text(config_path.read_text().replace(
        f'source_paths = ["{source}"]',
        f'source_paths = [{{path = "{source}", kind = "file_tree", label = "supporting-files"}}]',
    ))
    content = b"\x00\xffhistorical data\n"
    (source / "history.bin").write_bytes(content)
    (source / "._history.bin").write_bytes(b"\x00\x05\x16\x07\x00\x02\x00\x00" + bytes(18))
    (source / "session_index.jsonl").write_text('{"type":"session_meta","payload":{"id":"not-a-session"}}\n')
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.txt").write_text("excluded")
    (source / "linked-file").symlink_to(outside / "secret.txt")
    (source / "linked-directory").symlink_to(outside, target_is_directory=True)
    config = load_config(config_path)
    init_backend(config)

    def reject_codex_capture(*args):
        raise AssertionError("file_tree imports must not materialize a local Codex capture")

    monkeypatch.setattr(archive_sources, "_capture_file", reject_codex_capture)
    built = build_snapshot(config, machine_id="machine-test")
    assert not built.snapshots[0].warnings
    publish_snapshot(config, built.staging_root)
    assert verify_snapshot(config, built.snapshots[0].snapshot_id, deep=True)["status"] == "verified"
    assert query_catalog(config) == []
    records = query_catalog(config, client="files")
    assert len(records) == 3
    assert all(row.parse_status == "opaque" and row.session_id.startswith("file-") for row in records)
    dest = tmp_path / "restored"
    plan = build_restore_plan(config, destination=dest, client="files")
    assert restore_plan(config, plan)["status"] == "verified"
    assert (dest / ".codex/history.bin").read_bytes() == content
    assert (dest / ".codex/._history.bin").read_bytes() == (source / "._history.bin").read_bytes()


def test_sqlite_tree_snapshots_live_wal_db_and_is_archive_only(tmp_path: Path) -> None:
    config_path, _, _ = _config(tmp_path)
    app_data = tmp_path / "app-support" / "Data"
    app_data.mkdir(parents=True)
    config_path.write_text(
        config_path.read_text().replace(
            f'source_paths = ["{tmp_path / "home" / ".codex"}"]',
            f'source_paths = [{{path = "{app_data}", kind = "sqlite_tree", label = "gemini-app-config"}}]',
        )
    )
    store_path = app_data / "custom-local-mcp-servers.store"
    writer = sqlite3.connect(store_path)
    writer.execute("PRAGMA journal_mode=WAL")
    writer.execute("PRAGMA wal_autocheckpoint=0")
    writer.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
    writer.execute("INSERT INTO items (name) VALUES ('from-wal')")
    writer.commit()
    try:
        assert store_path.with_name(store_path.name + "-wal").is_file()
        (app_data / "settings.json").write_text('{"ok": true}\n', encoding="utf-8")
        (app_data / ".DS_Store").write_bytes(b"ignore")

        config = load_config(config_path)
        init_backend(config)
        cycle = archive_cycle(config, machine_id="machine-test", due_only=False, deep=True)
        assert cycle.status == "verified"

        records = query_catalog(config, client="files")
        paths = sorted(row.path for row in records)
        assert paths == [
            "files/gemini-app-config/custom-local-mcp-servers.store",
            "files/gemini-app-config/settings.json",
        ]
        by_path = {row.path: row for row in records}
        assert by_path["files/gemini-app-config/custom-local-mcp-servers.store"].parse_status == "sqlite"
        assert by_path["files/gemini-app-config/settings.json"].parse_status == "opaque"

        config.paths.import_root.mkdir(parents=True, exist_ok=True)
        assert mirror_stable_layer(config).status == "verified"
        prune_plan = build_prune_plan(
            config,
            now=datetime.now(UTC) + timedelta(days=365),
            preview_runner=_preview,
        )
        assert prune_plan.entries == ()
        assert prune_plan.skipped.get("client_archive_only") == 2

        dest = tmp_path / "restored-sqlite-tree"
        restore = build_restore_plan(config, destination=dest, client="files")
        assert restore_plan(config, restore)["status"] == "verified"
        restored_db = dest / "files" / "gemini-app-config" / "custom-local-mcp-servers.store"
        reader = sqlite3.connect(restored_db)
        try:
            assert reader.execute("PRAGMA quick_check(1)").fetchone() == ("ok",)
            assert reader.execute("SELECT name FROM items").fetchall() == [("from-wal",)]
        finally:
            reader.close()
        assert (dest / "files" / "gemini-app-config" / "settings.json").read_text(encoding="utf-8") == '{"ok": true}\n'
    finally:
        writer.close()


def test_codex_snapshot_publish_and_deep_verify_reuses_unchanged_objects(tmp_path: Path) -> None:
    config_path, source, backend = _config(tmp_path)
    config = load_config(config_path)
    _write_session(source / "sessions" / "2026" / "08" / "19" / "one.jsonl", "session-one", "one")
    _write_session(source / "archived_sessions" / "old.jsonl", "session-old", "old")
    init_backend(config)

    first = build_snapshot(config, machine_id="machine-test")
    published_first = publish_snapshot(config, first.staging_root)
    assert len(published_first) == 1
    assert published_first[0].snapshot.restic_snapshot_id
    first_snapshot_id = first.snapshots[0].snapshot_id
    assert verify_snapshot(config, first_snapshot_id, deep=True)["status"] == "verified"

    blobs_after_first = len(list((backend / "repo" / "data").iterdir()))
    assert blobs_after_first == 2

    # Unchanged repeat adds zero new content blobs.
    repeat = archive_cycle(config, machine_id="machine-test", due_only=False, deep=True)
    assert repeat.status == "verified"
    assert repeat.dedup is not None
    assert repeat.dedup["new_content_files"] == 0
    assert repeat.dedup["new_objects"] == 0
    assert repeat.dedup["reused_files"] == 2
    assert len(list((backend / "repo" / "data").iterdir())) == blobs_after_first

    # Changing one file adds only one new blob while reusing the unchanged file.
    _write_session(source / "sessions" / "2026" / "08" / "19" / "one.jsonl", "session-one", "changed")
    second = build_snapshot(config, machine_id="machine-test")
    publish_snapshot(config, second.staging_root)
    second_snapshot_id = second.snapshots[0].snapshot_id
    assert verify_snapshot(config, second_snapshot_id, deep=True)["status"] == "verified"
    assert len(list((backend / "repo" / "data").iterdir())) == 3


def test_snapshot_capture_uses_same_filesystem_hardlinks_and_preserves_plaintext(tmp_path: Path, monkeypatch) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    session = source / "sessions" / "2026" / "08" / "19" / "one.jsonl"
    content = b'{"private":"retain exact bytes"}\n' + bytes(range(256))
    session.write_bytes(content)
    init_backend(config)
    real_link = archive_ops.os.link
    linked: list[tuple[Path, Path]] = []

    def record_link(source_path, destination_path, *args, **kwargs):
        linked.append((Path(source_path), Path(destination_path)))
        return real_link(source_path, destination_path, *args, **kwargs)

    monkeypatch.setattr(archive_ops.os, "link", record_link)
    built = build_snapshot(config, machine_id="machine-test")

    assert linked
    assert all(source_path.is_relative_to(built.staging_root / "_capture") for source_path, _ in linked)
    assert all(destination_path.is_relative_to(built.staging_root) for _, destination_path in linked)
    linked_names = [(source_path.name, destination_path.name) for source_path, destination_path in linked]
    assert linked_names == [("one.jsonl", "one.jsonl")]
    assert not (built.staging_root / "_capture").exists()
    source_dir = built.staging_root / built.snapshots[0].source.source_id
    payload_root = Path(json.loads((source_dir / "stage.json").read_text(encoding="utf-8"))["payload_root"])
    payload = payload_root / built.manifests[0].files[0].member
    assert payload.read_bytes() == content


def test_materialize_staged_payload_unlinks_target_before_hardlink(tmp_path: Path) -> None:
    capture = tmp_path / "capture"
    payload = tmp_path / "payload"
    source = capture / "session.jsonl"
    target = payload / "session.jsonl"
    source.parent.mkdir()
    target.parent.mkdir()
    source.write_text("new\n", encoding="utf-8")
    target.write_text("old\n", encoding="utf-8")

    archive_ops._materialize_staged_payload(capture, payload, ["session.jsonl"])

    assert target.read_text(encoding="utf-8") == "new\n"
    assert os.stat(source).st_ino == os.stat(target).st_ino


def test_compact_archive_prunes_only_orphaned_catalog_segments(tmp_path: Path) -> None:
    from tests.test_archive_compact import _setup as setup_archive
    from agent_session_vault.archive_compact import compact_archive

    _, config, source = setup_archive(tmp_path)
    _write_session(source / "archived_sessions" / "a.jsonl", "s-a", "alpha")
    init_backend(config)
    assert archive_cycle(config, machine_id="machine-1", due_only=False).status == "verified"
    _write_session(source / "archived_sessions" / "b.jsonl", "s-b", "beta")
    assert archive_cycle(config, machine_id="machine-1", due_only=False).status == "verified"

    backend = archive_ops.archive_backend(config)
    backend_dir = backend.root / "catalog" / "segments" / "machine-1"
    orphan = backend_dir / f"snap-orphan-{os.getpid()}.json"
    orphan.write_text("{}\n", encoding="utf-8")
    active = {path.name for path in backend.iter_snapshot_dirs()}
    dry = compact_archive(config, keep_last=1, dry_run=True, machine_id="machine-1")
    assert dry["catalog_segments_pruned"] == 0
    assert orphan.is_file()

    applied = compact_archive(config, keep_last=1, dry_run=False, verify=False, machine_id="machine-1")
    current = {path.name for path in backend.iter_snapshot_dirs()}
    assert len(active - current) == 1
    assert applied["catalog_segments_pruned"] == 2
    assert not orphan.exists()
    assert all(not (backend_dir / f"{snapshot_id}.json").exists() for snapshot_id in active - current)
    assert len(list(backend_dir.glob("*.json"))) == len(current)


def test_codex_snapshot_includes_and_parses_zstd_session(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    zstd_path = source / "archived_sessions" / "old.jsonl.zst"
    _write_zstd_session(zstd_path, "session-zstd", "old")

    scanned = scan_codex_sources(config)
    records = [item.record for item in scanned.files if item.source_path == zstd_path]
    assert len(records) == 1
    assert records[0].session_id == "session-zstd"
    assert records[0].parse_status == "parsed"
    assert records[0].end_at == "2026-08-19T01:02:03+00:00"


def test_zstd_prune_does_not_require_tokscale_projection(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    old = source / "archived_sessions" / "old.jsonl.zst"
    _write_zstd_session(old, "session-zstd", "old")
    init_backend(config)
    built = build_snapshot(config, machine_id=_current_machine_id(config))
    publish_snapshot(config, built.staging_root)

    unrelated_projection = config.paths.import_root / "unrelated.jsonl"
    unrelated_projection.parent.mkdir(parents=True, exist_ok=True)
    unrelated_projection.write_text("projection\n", encoding="utf-8")
    state_path = config.paths.import_root / "local-home" / ".local-home-projection-state.json"
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(
        json.dumps(
            {
                "status": "valid",
                "files": {"/unrelated/source.jsonl": {"destination": str(unrelated_projection)}},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    assert mirror_stable_layer(config).status == "verified"

    plan = build_prune_plan(config, now=datetime(2026, 9, 20, tzinfo=UTC), preview_runner=_preview)
    assert len(plan.entries) == 1
    assert plan.entries[0].source_path == str(old)
    assert plan.entries[0].projection_path == ""

    result = apply_prune_plan(config, plan, preview_runner=_preview)
    assert result["status"] == "verified"
    assert result["deleted_file_count"] == 1
    assert not old.exists()


def test_catalog_and_staging_restore_round_trip_selected_session(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    _write_session(source / "sessions" / "2026" / "08" / "19" / "one.jsonl", "session-one", "one")
    _write_session(source / "archived_sessions" / "old.jsonl", "session-old", "old")
    init_backend(config)
    result = build_snapshot(config, machine_id="machine-test")
    publish_snapshot(config, result.staging_root)

    destination = tmp_path / "restore"
    plan = build_restore_plan(config, destination=destination, session_id="session-one")
    restored = restore_plan(config, plan)
    assert restored["status"] == "verified"
    restored_files = list(destination.rglob("*.jsonl"))
    assert len(restored_files) == 1
    assert "session-one" in restored_files[0].read_text(encoding="utf-8")


def test_snapshot_preserves_session_moved_and_appended_after_scan(tmp_path: Path, monkeypatch) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    live = source / "sessions/2026/08/19/one.jsonl"
    archived = source / "archived_sessions/one.jsonl"
    _write_session(live, "session-one", "original conversation")
    content = live.read_bytes()
    init_backend(config)
    real_materialize = archive_ops._materialize_staged_payload

    appended = b'{"type":"event","timestamp":"2026-08-19T01:00:00Z"}\n'

    def move_before_materialize(capture_root, payload_root, members):
        live.rename(archived)
        with archived.open("ab") as output:
            output.write(appended)
        return real_materialize(capture_root, payload_root, members)

    monkeypatch.setattr(archive_ops, "_materialize_staged_payload", move_before_materialize)
    result = archive_cycle(config, machine_id="machine-test", due_only=False)

    assert result.status == "verified"
    assert result.staging_cleanup == "removed"
    assert not live.exists()
    assert archived.read_bytes() == content + appended
    destination = tmp_path / "restore"
    plan = build_restore_plan(config, destination=destination, session_id="session-one")
    assert restore_plan(config, plan)["status"] == "verified"
    assert next(destination.rglob("*.jsonl")).read_bytes() == content


def test_snapshot_captures_session_archived_during_discovery(tmp_path: Path, monkeypatch) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    live = source / "sessions/2026/08/19/one.jsonl"
    archived = source / "archived_sessions/one.jsonl"
    _write_session(live, "session-one", "original conversation")
    init_backend(config)
    real_capture = archive_sources._capture_file
    moved = False

    def move_before_capture(path, destination):
        nonlocal moved
        if path == live and not moved:
            live.rename(archived)
            moved = True
        return real_capture(path, destination)

    monkeypatch.setattr(archive_sources, "_capture_file", move_before_capture)
    built = build_snapshot(config, machine_id="machine-test")

    assert any(warning.startswith("relocated-during-capture:") for warning in built.snapshots[0].warnings)
    assert {record.session_id for record in built.manifests[0].files} == {"session-one"}
    publish_snapshot(config, built.staging_root)
    assert verify_snapshot(config, built.snapshots[0].snapshot_id, deep=True)["status"] == "verified"


def test_snapshot_capture_rejects_symlink_replacement(tmp_path: Path, monkeypatch) -> None:
    config_path, source, backend = _config(tmp_path)
    config = load_config(config_path)
    live = source / "sessions/2026/08/19/one.jsonl"
    _write_session(live, "session-one", "conversation")
    outside = tmp_path / "outside.jsonl"
    _write_session(outside, "secret", "must not be followed")
    init_backend(config)
    real_capture = archive_sources._capture_file

    def replace_before_capture(path, destination):
        live.unlink()
        live.symlink_to(outside)
        return real_capture(path, destination)

    monkeypatch.setattr(archive_sources, "_capture_file", replace_before_capture)
    result = archive_cycle(config, machine_id="machine-test", due_only=False)
    assert result.status == "failed"
    assert "not a link" in result.error
    assert not list((backend / "snapshots").rglob("COMMITTED"))


def test_archive_cycle_returns_terminal_failure_without_publishing_incomplete_snapshot(tmp_path: Path, monkeypatch, capsys) -> None:
    from agent_session_vault.cli import main

    config_path, source, backend = _config(tmp_path)
    config = load_config(config_path)
    _write_session(source / "archived_sessions/old.jsonl", "session-old", "old")
    init_backend(config)
    state = resolve_active_config_dir(config.paths.home) / "archive-cycle-state.json"
    state.parent.mkdir(parents=True, exist_ok=True)
    state.write_text('{"last_verified_at":"2026-01-01T00:00:00Z"}\n')
    before = state.read_bytes()

    # Simulate a staging materialization failure before publish.
    def fail_materialize(*args, **kwargs):
        raise ValueError("missing staged archive member")

    monkeypatch.setattr(archive_ops, "_materialize_staged_payload", fail_materialize)
    exit_code = main([
        "--config", str(config_path), "ops", "archive-cycle", "--machine-id", "machine-test",
        "--no-due-only", "--deep", "--json",
    ])
    result = json.loads(capsys.readouterr().out)

    assert exit_code == 2
    assert result["status"] == "failed"
    assert result["reason"] == "snapshot_build_failed"
    assert result["staging_cleanup"] == "retained"
    assert "missing staged archive member" in result["error"]
    assert result["staging_root"] == str(config.archive.staging_root / result["cycle_id"])
    assert state.read_bytes() == before
    assert not list((backend / "snapshots").rglob("COMMITTED"))


@pytest.mark.parametrize("backup_error", [
    OSError("archive write failed"),
    subprocess.CalledProcessError(1, ["restic"]),
    RuntimeError("restic backup failed"),
])
def test_archive_cycle_reports_backup_errors_as_terminal_json(tmp_path: Path, monkeypatch, capsys, backup_error) -> None:
    from agent_session_vault.cli import main
    from agent_session_vault.archive_backend import ResticArchiveBackend

    config_path, source, backend = _config(tmp_path)
    config = load_config(config_path)
    _write_session(source / "archived_sessions/old.jsonl", "session-old", "old")
    init_backend(config)

    def fail_backup(*args, **kwargs):
        raise backup_error

    monkeypatch.setattr(ResticArchiveBackend, "backup_source", fail_backup)
    exit_code = main(["--config", str(config_path), "ops", "archive-cycle", "--no-due-only", "--json"])
    result = json.loads(capsys.readouterr().out)
    assert exit_code == 2
    assert result["status"] == "failed"
    assert result["reason"] == "snapshot_publish_failed"
    assert type(backup_error).__name__ in result["error"]
    assert result["staging_cleanup"] == "retained"
    assert Path(result["staging_root"]).is_dir()
    assert not list((backend / "snapshots").rglob("COMMITTED"))


def test_staging_restore_reuses_hardlinked_codex_session_content(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    session = source / "sessions" / "2026" / "08" / "19" / "one.jsonl"
    _write_session(session, "session-one", "one")
    os.link(session, source / "archived_sessions" / "one.jsonl")
    init_backend(config)
    result = build_snapshot(config, machine_id="machine-test")
    publish_snapshot(config, result.staging_root)
    assert verify_snapshot(config, result.snapshots[0].snapshot_id, deep=True)["status"] == "verified"

    destination = tmp_path / "restore"
    plan = build_restore_plan(config, destination=destination, session_id="session-one")
    restored = restore_plan(config, plan)
    assert restored["restored_files"] == 2
    restored_files = sorted(destination.rglob("*.jsonl"))
    assert len(restored_files) == 2
    assert restored_files[0].read_bytes() == restored_files[1].read_bytes()


@pytest.mark.parametrize("phase", ["snapshot_publish", "snapshot_verify", "cycle_receipt_write"])
def test_archive_cycle_reports_late_phase_failures_without_repeating_work(tmp_path, monkeypatch, phase):
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    _write_session(source / "archived_sessions/old.jsonl", "session-old", "old")
    init_backend(config)
    def fail(*args, **kwargs):
        raise OSError("simulated NAS failure")
    target = {"snapshot_publish": "publish_snapshot", "snapshot_verify": "verify_snapshot", "cycle_receipt_write": "receipt"}[phase]
    monkeypatch.setattr(archive_ops, target, fail)
    result = archive_cycle(config, machine_id="machine-test", due_only=False)
    assert result.status == "failed" and result.reason == phase + "_failed"
    assert "simulated NAS failure" in result.error
    if phase == "cycle_receipt_write":
        assert result.staging_cleanup == "removed" and not Path(result.staging_root).exists()
    else:
        assert Path(result.staging_root).exists()
    if phase != "snapshot_publish":
        assert result.snapshot_ids


def test_missing_codex_source_is_reported_without_creating_a_snapshot(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    init_backend(config)
    shutil.rmtree(source)
    result = build_snapshot(config, machine_id="machine-test")
    assert result.snapshots == ()
    assert str(source) in result.scan.missing_sources


def test_archive_cycle_skips_when_cadence_is_not_reached_and_history_is_covered(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    _write_session(source / "archived_sessions" / "old.jsonl", "session-old", "old")
    init_backend(config)
    sibling = config.archive.staging_root / "previous-cycle" / "diagnostic.txt"
    sibling.parent.mkdir(parents=True)
    sibling.write_text("retained", encoding="utf-8")
    first = archive_cycle(config, machine_id="machine-test", due_only=False)
    assert first.status == "verified"
    assert first.staging_cleanup == "removed"
    assert not (config.archive.staging_root / first.cycle_id).exists()
    assert sibling.read_text(encoding="utf-8") == "retained"
    assert (source / "archived_sessions" / "old.jsonl").is_file()
    assert all(verify_snapshot(config, snapshot_id, deep=True)["status"] == "verified" for snapshot_id in first.snapshot_ids)
    second = archive_cycle(config, machine_id="machine-test", due_only=True)
    assert second.status == "not_due"
    assert second.reason == "cadence_not_reached_and_archived_sessions_covered"


def test_archive_cycle_runs_before_cadence_for_uncovered_archived_session(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    _write_session(source / "archived_sessions" / "old.jsonl", "session-old", "old")
    init_backend(config)
    first = archive_cycle(config, machine_id="machine-test", due_only=False)
    assert first.status == "verified"

    _write_session(source / "archived_sessions" / "new.jsonl", "session-new", "new")
    second = archive_cycle(config, machine_id="machine-test", due_only=True)

    assert second.status == "verified"
    assert second.snapshot_ids != first.snapshot_ids
    assert all(verify_snapshot(config, snapshot_id, deep=True)["status"] == "verified" for snapshot_id in second.snapshot_ids)


def test_archive_cycle_runs_before_cadence_for_changed_archived_session(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    archived = source / "archived_sessions" / "old.jsonl"
    _write_session(archived, "session-old", "old")
    init_backend(config)
    first = archive_cycle(config, machine_id="machine-test", due_only=False)
    assert first.status == "verified"

    _write_session(archived, "session-old", "changed")
    second = archive_cycle(config, machine_id="machine-test", due_only=True)

    assert second.status == "verified"
    assert second.snapshot_ids != first.snapshot_ids


def test_archive_cycle_does_not_bypass_cadence_for_live_session_change(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    live = source / "sessions" / "2026" / "08" / "19" / "one.jsonl"
    _write_session(live, "session-one", "one")
    _write_session(source / "archived_sessions" / "old.jsonl", "session-old", "old")
    init_backend(config)
    first = archive_cycle(config, machine_id="machine-test", due_only=False)
    assert first.status == "verified"

    _write_session(live, "session-one", "changed")
    second = archive_cycle(config, machine_id="machine-test", due_only=True)

    assert second.status == "not_due"
    assert second.reason == "cadence_not_reached_and_archived_sessions_covered"


def test_archive_cycle_refuses_not_due_for_snapshot_that_fails_deep_verification(tmp_path: Path) -> None:
    config_path, source, backend = _config(tmp_path)
    config = load_config(config_path)
    _write_session(source / "archived_sessions" / "old.jsonl", "session-old", "old")
    init_backend(config)
    first = archive_cycle(config, machine_id="machine-test", due_only=False)
    assert first.status == "verified"
    manifest_path = next((backend / "snapshots").rglob("manifest.json"))
    manifest_path.write_text(
        manifest_path.read_text(encoding="utf-8").replace("session-old", "session-corrupt"),
        encoding="utf-8",
    )

    result = archive_cycle(config, machine_id="machine-test", due_only=True)
    assert result.status == "failed" and result.reason == "archive_admission_failed"
    assert "latest archive snapshot is not deeply verified" in result.error


def test_archive_cycle_retains_staging_when_cycle_is_partial(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    missing = tmp_path / "missing-codex"
    config_path.write_text(
        config_path.read_text(encoding="utf-8").replace(
            f'source_paths = ["{source}"]',
            f'source_paths = ["{source}", "{missing}"]',
        ),
        encoding="utf-8",
    )
    config = load_config(config_path)
    _write_session(source / "archived_sessions" / "old.jsonl", "session-old", "old")
    init_backend(config)

    result = archive_cycle(config, machine_id="machine-test", due_only=False)

    assert result.status == "partial"
    assert result.staging_cleanup == "retained"
    assert (config.archive.staging_root / result.cycle_id).is_dir()


@pytest.mark.parametrize("cleanup_error", [OSError("cleanup failed"), ValueError("unsafe staging path")])
def test_archive_cycle_reports_partial_when_staging_cleanup_fails(tmp_path: Path, monkeypatch, cleanup_error) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    _write_session(source / "archived_sessions" / "old.jsonl", "session-old", "old")
    init_backend(config)

    def _fail_cycle_cleanup(*args, **kwargs):
        raise cleanup_error

    monkeypatch.setattr(archive_ops, "_cleanup_cycle_staging", _fail_cycle_cleanup)

    result = archive_cycle(config, machine_id="machine-test", due_only=False)

    assert result.status == "partial"
    assert result.reason == "staging_cleanup_failed"
    assert result.staging_cleanup == "failed"
    assert (config.archive.staging_root / result.cycle_id).is_dir()
    assert not (resolve_active_config_dir(config.paths.home) / "archive-cycle-state.json").exists()
    receipts = [json.loads(path.read_text(encoding="utf-8")) for path in (config.archive.root / "receipts").rglob("*.json")]
    cycle_receipt = next(item for item in receipts if item["operation"] == "archive-cycle")
    assert cycle_receipt["status"] == "partial"
    assert cycle_receipt["details"]["staging_cleanup"] == "failed"


def test_cleanup_cycle_staging_rejects_paths_outside_configured_root(tmp_path: Path) -> None:
    config_path, _, _ = _config(tmp_path)
    config = load_config(config_path)
    outside = tmp_path / "cycle-outside"
    outside.mkdir()

    with pytest.raises(ValueError, match="outside the configured root"):
        archive_ops._cleanup_cycle_staging(config, outside, outside.name)

    assert outside.is_dir()


def test_cleanup_cycle_staging_rejects_symlink_without_touching_target(tmp_path: Path) -> None:
    config_path, _, _ = _config(tmp_path)
    config = load_config(config_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    marker = outside / "keep.txt"
    marker.write_text("retained", encoding="utf-8")
    config.archive.staging_root.mkdir()
    candidate = config.archive.staging_root / "cycle-test"
    candidate.symlink_to(outside, target_is_directory=True)

    with pytest.raises(ValueError, match="must not be symlinks"):
        archive_ops._cleanup_cycle_staging(config, candidate, candidate.name)

    assert marker.read_text(encoding="utf-8") == "retained"
    assert candidate.is_symlink()


def test_deep_verify_detects_manifest_checksum_corruption(tmp_path: Path) -> None:
    config_path, source, backend = _config(tmp_path)
    config = load_config(config_path)
    _write_session(source / "archived_sessions" / "old.jsonl", "session-old", "old")
    init_backend(config)
    result = build_snapshot(config, machine_id="machine-test")
    published = publish_snapshot(config, result.staging_root)
    manifest_path = published[0].snapshot_dir / "manifest.json"
    manifest_path.write_text(manifest_path.read_text(encoding="utf-8").replace("session-old", "session-corrupt"), encoding="utf-8")
    verification = verify_snapshot(config, result.snapshots[0].snapshot_id, deep=True)
    assert verification["status"] == "failed"
    assert "manifest_checksum_mismatch" in verification["failures"]


def test_prune_plan_requires_snapshot_projection_and_stable_coverage_then_preserves_tokscale(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    old = source / "archived_sessions" / "old.jsonl"
    _write_session(old, "session-old", "old")
    init_backend(config)
    built = build_snapshot(config, machine_id=_current_machine_id(config))
    publish_snapshot(config, built.staging_root)
    projected = _prepare_projection_and_stable(config, old)

    plan = build_prune_plan(config, now=datetime(2026, 9, 20, tzinfo=UTC), preview_runner=_preview)
    assert len(plan.entries) == 1
    assert plan.entries[0].source_path == str(old)
    assert plan.entries[0].projection_path == str(projected)
    plan_path = write_prune_plan(plan, tmp_path / "prune-plan.json")
    loaded = load_prune_plan(plan_path)
    assert loaded.plan_digest == plan.plan_digest

    result = apply_prune_plan(config, loaded, preview_runner=_preview)
    assert result["status"] == "verified"
    assert result["deleted_file_count"] == 1
    assert not old.exists()
    assert projected.is_file()


def test_prune_plan_skips_session_hardlinks(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    active = source / "sessions" / "2026" / "08" / "19" / "one.jsonl"
    _write_session(active, "session-one", "old")
    archived = source / "archived_sessions" / "one.jsonl"
    os.link(active, archived)
    init_backend(config)
    built = build_snapshot(config, machine_id=_current_machine_id(config))
    publish_snapshot(config, built.staging_root)
    _prepare_projection_and_stable(config, archived)

    plan = build_prune_plan(config, now=datetime(2026, 9, 20, tzinfo=UTC), preview_runner=_preview)
    assert not plan.entries
    assert plan.skipped["shared_with_sessions"] == 1
    assert archived.exists()


def test_prune_apply_refuses_source_changed_after_plan(tmp_path: Path) -> None:
    config_path, source, _ = _config(tmp_path)
    config = load_config(config_path)
    old = source / "archived_sessions" / "old.jsonl"
    _write_session(old, "session-old", "old")
    init_backend(config)
    built = build_snapshot(config, machine_id=_current_machine_id(config))
    publish_snapshot(config, built.staging_root)
    _prepare_projection_and_stable(config, old)
    plan = build_prune_plan(config, now=datetime(2026, 9, 20, tzinfo=UTC), preview_runner=_preview)

    _write_session(old, "session-old", "changed")
    with pytest.raises(ValueError, match="metadata changed|checksum changed"):
        apply_prune_plan(config, plan, preview_runner=_preview)
    assert old.exists()


def test_multi_source_prune_and_due_check_run_repo_check_once(tmp_path: Path, monkeypatch) -> None:
    config_path, codex, _ = _config(tmp_path)
    ide_root = codex.parent / ".gemini/antigravity-ide"
    cli_root = codex.parent / ".gemini/antigravity-cli"
    ide_root.mkdir(parents=True)
    cli_root.mkdir(parents=True)
    _archive_source_paths(
        config_path,
        f'{{path = "{ide_root}", kind = "antigravity_root", label = "ide", cold_age_days = 1}}',
        f'{{path = "{cli_root}", kind = "antigravity_root", label = "cli", cold_age_days = 1}}',
    )
    now = datetime(2026, 9, 20, tzinfo=UTC)
    cold = now - timedelta(days=5)
    _antigravity_session(ide_root, "ide-old", cold)
    _antigravity_session(cli_root, "cli-old", cold)
    config = load_config(config_path)
    init_backend(config)
    machine_id = _current_machine_id(config)
    assert archive_cycle(config, due_only=False, deep=True).status == "verified"
    config.paths.import_root.mkdir()
    assert mirror_stable_layer(config).status == "verified"

    original_verify = archive_ops.ResticArchiveBackend.verify_snapshot
    calls: list[tuple[bool, bool]] = []

    def record_verify(backend, snapshot_dir, *, deep=False, run_repo_check=True):
        calls.append((deep, run_repo_check))
        return original_verify(backend, snapshot_dir, deep=deep, run_repo_check=run_repo_check)

    monkeypatch.setattr(archive_ops.ResticArchiveBackend, "verify_snapshot", record_verify)

    assert not archive_ops._has_uncovered_archived_sessions(config, machine_id)
    assert calls == [(True, True), (True, False)]

    calls.clear()
    plan = build_prune_plan(config, now=now, preview_runner=_preview)
    assert calls == [(True, True), (True, False)]
    assert {entry.session_id for entry in plan.entries} == {"ide-old", "cli-old"}

    calls.clear()
    result = apply_prune_plan(config, plan, preview_runner=_preview)
    assert result["status"] == "verified"
    assert calls == [(True, True), (True, False)]


def test_antigravity_capture_copies_recent_files_within_24h_to_isolate_live_writes(tmp_path: Path) -> None:
    config_path, codex, _ = _config(tmp_path)
    root = codex.parent / ".gemini/antigravity"
    _archive_source_paths(config_path, f'{{path = "{root}", kind = "antigravity_root"}}')
    config = load_config(config_path)
    init_backend(config)

    recent_time = datetime.now(UTC) - timedelta(minutes=10)
    _, transcript, _ = _antigravity_session(root, "live-idle-10m", recent_time)
    built = build_snapshot(config, machine_id=_current_machine_id(config))
    manifest = built.manifests[0]
    payload = built.staging_root / manifest.source.source_id / "payload"
    staged = payload / transcript.relative_to(root)
    assert not staged.samefile(transcript)

    transcript.write_text('{"created_at":"2026-09-20T00:00:00Z"}\n{"updated":true}\n', encoding="utf-8")
    published = publish_snapshot(config, built.staging_root)
    assert len(published) == 1
    assert any(item.member == transcript.relative_to(root).as_posix() for item in published[0].manifests[0].files)


def _create_openclaw_agent_db(path: Path, rows: list[tuple[str, int, str, int]], *, keep_open: bool = False):
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.executescript(
        "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;"
        "CREATE TABLE session_windows(session_id TEXT PRIMARY KEY, model_provider TEXT, model TEXT);"
        "INSERT INTO session_windows VALUES('session-main','gflab','deepseek-flash');"
        "CREATE TABLE transcript_events(session_id TEXT, seq INTEGER, event_json TEXT, created_at INTEGER);"
    )
    conn.commit()
    if rows:
        conn.executemany("INSERT INTO transcript_events VALUES(?,?,?,?)", rows)
        conn.commit()
    if keep_open:
        return conn
    conn.close()
    return None


@pytest.mark.parametrize(
    "backend",
    [
        "fake",
        pytest.param(
            "restic",
            marks=[
                pytest.mark.restic_integration,
                pytest.mark.skipif(shutil.which("restic") is None, reason="restic executable is unavailable"),
            ],
        ),
    ],
)
def test_openclaw_online_sqlite_snapshot_dedup_and_staging_restore(tmp_path: Path, capsys, backend: str) -> None:
    config_path, codex, _ = _config(tmp_path)
    home = codex.parent
    root = home / ".openclaw"
    _archive_source_paths(config_path, f'{{path = "{root}", kind = "openclaw_root", label = "openclaw"}}')
    config = load_config(config_path)

    old = datetime(2026, 8, 1, tzinfo=UTC)
    t1_ms, t2_ms, t3_ms = 1794200000000, 1794300000000, 1794400000000
    main_db = root / "agents/main/agent/openclaw-agent.sqlite"
    main_conn = _create_openclaw_agent_db(
        main_db,
        [
            ("session-main", 1, '{"type":"message","id":"m1"}', t1_ms),
            ("session-main", 2, '{"type":"message","id":"m2"}', t2_ms),
        ],
        keep_open=True,
    )
    state_db = root / "state/openclaw.sqlite"
    state_db.parent.mkdir(parents=True, exist_ok=True)
    state_conn = sqlite3.connect(state_db)
    state_conn.executescript(
        "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;"
        "CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT);"
        "INSERT INTO kv VALUES('status','live-in-wal');"
    )
    state_conn.commit()
    try:
        assert (root / "agents/main/agent/openclaw-agent.sqlite-wal").stat().st_size > 0
        assert (root / "state/openclaw.sqlite-wal").stat().st_size > 0

        empty_db = root / "agents/empty/agent/empty.sqlite"
        empty_db.parent.mkdir(parents=True, exist_ok=True)
        empty_db.write_bytes(b"")

        root_cfg = root / "openclaw.json"
        root_cfg.write_text('{"version":1}\n', encoding="utf-8")
        os.utime(root_cfg, (old.timestamp(), old.timestamp()))
        active_log = root / "agents/main/sessions/active.jsonl"
        active_log.parent.mkdir(parents=True, exist_ok=True)
        active_log.write_text('{"ok":true}\n', encoding="utf-8")

        excluded_paths = [
            root / "tools/node/bin/node",
            root / "deployment/pkg.bin",
            root / "tmp/scratch.txt",
            root / "models/model.gguf",
            root / "browser/cache.bin",
            root / "npm/pkg.tgz",
            root / "cache/c.bin",
            root / "locks/a.lock",
            root / "logs/gateway.log",
            root / "local-plugins/foo/node_modules/pkg/index.js",
            root / "agents/main/agent/codex-home/.tmp/x",
            root / "workspace/tmp/t.txt",
            root / "agents/main/agent/codex-home/thread-writer-locks/l.lock",
            root / "workspace/__pycache__/a.pyc",
            root / "workspace/.venv/bin/py",
            root / "workspace/.git/HEAD",
            root / ".DS_Store",
            root / "agents/main/agent/openclaw-agent.sqlite.generation-lock.sqlite",
            root / "agents/main/agent/openclaw-agent.sqlite.generation-writer.sqlite",
            root / "agents/main/agent/openclaw-agent.sqlite.reindex-lock.sqlite",
            root / "agents/main/agent/openclaw-agent.sqlite.seal",
            root / "agents/main/agent/app.lock",
            root / "agents/main/agent/run.pid",
            root / "agents/main/agent/ipc.sock",
        ]
        for excluded in excluded_paths:
            excluded.parent.mkdir(parents=True, exist_ok=True)
            excluded.write_text("excluded", encoding="utf-8")
        (root / "workspace").mkdir(parents=True, exist_ok=True)
        (root / "workspace/link.txt").symlink_to(root_cfg)
        (root / "linked-dir").symlink_to(root / "tmp", target_is_directory=True)

        init_backend(config)
        first = archive_cycle(config, due_only=False, deep=True)
        assert first.status == "verified", first
        assert first.staging_cleanup == "removed"
        assert len(first.verifications) == 1 and first.verifications[0]["deep"] is True

        catalog = query_catalog(config, client="openclaw")
        catalog_paths = {row.path for row in catalog}
        expected_paths = {
            ".openclaw/openclaw.json",
            ".openclaw/agents/main/agent/openclaw-agent.sqlite",
            ".openclaw/agents/main/sessions/active.jsonl",
            ".openclaw/agents/empty/agent/empty.sqlite",
            ".openclaw/state/openclaw.sqlite",
        }
        assert catalog_paths == expected_paths
        by_path = {row.path: row for row in catalog}
        assert by_path[".openclaw/openclaw.json"].session_id == "openclaw:root"
        assert by_path[".openclaw/openclaw.json"].parse_status == "opaque"
        assert by_path[".openclaw/state/openclaw.sqlite"].session_id == "openclaw:state"
        assert by_path[".openclaw/state/openclaw.sqlite"].parse_status == "sqlite"
        main_row = by_path[".openclaw/agents/main/agent/openclaw-agent.sqlite"]
        assert main_row.session_id == "agent:main"
        assert main_row.parse_status == "sqlite"
        assert main_row.start_at == datetime.fromtimestamp(t1_ms / 1000.0, UTC).isoformat()
        assert main_row.end_at == datetime.fromtimestamp(t2_ms / 1000.0, UTC).isoformat()

        published_snap = archive_ops.archive_backend(config).load_verified_metadata(
            archive_ops.archive_backend(config).iter_snapshot_dirs()[0]
        )
        main_manifest_rec = next(
            rec for rec in published_snap.manifests[0].files if rec.path == ".openclaw/agents/main/agent/openclaw-agent.sqlite"
        )
        assert main_manifest_rec.time_source == "sqlite_event"

        second = archive_cycle(config, due_only=False, deep=True)
        assert second.status == "verified"
        assert second.dedup is not None
        assert second.dedup["new_content_files"] == 0
        assert second.dedup["new_objects"] == 0
        assert second.dedup["reused_files"] == len(expected_paths)

        main_conn.execute(
            "INSERT INTO transcript_events VALUES(?,?,?,?)",
            ("session-main", 3, '{"type":"message","id":"m3"}', t3_ms),
        )
        main_conn.commit()
        third = archive_cycle(config, due_only=False, deep=True)
        assert third.status == "verified"
        assert third.dedup is not None
        assert third.dedup["new_content_files"] == 1
        assert third.dedup["reused_files"] == len(expected_paths) - 1
    finally:
        main_conn.close()
        state_conn.close()

    restore_dir = tmp_path / "restored-openclaw"
    plan_path = tmp_path / "restore-openclaw.json"
    args = ["--config", str(config_path), "archive"]
    assert main([
        *args, "plan-restore", "--destination", str(restore_dir), "--client", "openclaw",
        "--session-id", "agent:main", "--plan-path", str(plan_path), "--json",
    ]) == 0
    assert json.loads(capsys.readouterr().out)["mode"] == "staging"
    assert main([*args, "restore", "--plan", str(plan_path), "--json"]) == 0
    restored_payload = json.loads(capsys.readouterr().out)
    assert restored_payload["status"] == "verified"
    assert restored_payload["sqlite_verified_files"] == 1
    restored_db = restore_dir / ".openclaw/agents/main/agent/openclaw-agent.sqlite"
    assert restored_db.is_file()
    assert not any(
        p.name.endswith(("-wal", "-shm", "-journal")) for p in restore_dir.rglob("*")
    )
    os.chmod(restored_db, 0o400)
    os.chmod(restored_db.parent, 0o500)
    try:
        with sqlite3.connect(restored_db.as_uri() + "?mode=ro", uri=True) as ro:
            assert ro.execute("PRAGMA quick_check(1)").fetchone()[0] == "ok"
            rows = ro.execute("SELECT seq, event_json FROM transcript_events ORDER BY seq").fetchall()
            assert [seq for seq, _ in rows] == [1, 2, 3]
    finally:
        os.chmod(restored_db.parent, 0o700)
        os.chmod(restored_db, 0o600)


def test_openclaw_sqlite_corruption_fails_closed(tmp_path: Path, monkeypatch) -> None:
    config_path, codex, backend = _config(tmp_path)
    root = codex.parent / ".openclaw"
    _archive_source_paths(config_path, f'{{path = "{root}", kind = "openclaw_root"}}')
    config = load_config(config_path)
    init_backend(config)

    bad_db = root / "agents/main/agent/openclaw-agent.sqlite"
    bad_db.parent.mkdir(parents=True, exist_ok=True)
    bad_db.write_bytes(b"not-a-sqlite-database")
    failed = archive_cycle(config, due_only=False, deep=True)
    assert failed.status == "failed"
    assert failed.reason == "snapshot_build_failed"
    assert "invalid header" in (failed.error or "")
    assert not list((backend / "snapshots").rglob("COMMITTED"))

    bad_db.unlink()
    _create_openclaw_agent_db(bad_db, [("session-main", 1, '{"id":"m1"}', 1794200000000)])
    raw = bytearray(bad_db.read_bytes())
    assert len(raw) >= 8192
    for offset in range(4096, len(raw)):
        raw[offset] ^= 0xFF
    bad_db.write_bytes(bytes(raw))
    failed_btree = archive_cycle(config, due_only=False, deep=True)
    assert failed_btree.status == "failed"
    assert failed_btree.reason == "snapshot_build_failed"
    assert not list((backend / "snapshots").rglob("COMMITTED"))

    bad_db.unlink()
    _create_openclaw_agent_db(bad_db, [("session-main", 1, '{"id":"m1"}', 1794200000000)])
    ok = archive_cycle(config, due_only=False, deep=True)
    assert ok.status == "verified"

    restore_dir = tmp_path / "restore-corrupt"
    plan = build_restore_plan(config, destination=restore_dir, client="openclaw", session_id="agent:main")
    monkeypatch.setattr(
        archive_restore,
        "_verify_sqlite_file",
        lambda path: (_ for _ in ()).throw(ValueError(f"SQLite integrity check failed: {path}")),
    )
    with pytest.raises(ValueError, match="SQLite integrity check failed"):
        restore_plan(config, plan)
    assert not (restore_dir / ".openclaw/agents/main/agent/openclaw-agent.sqlite").exists()


def test_openclaw_capture_links_only_cold_non_sqlite_and_detects_mutation(tmp_path: Path) -> None:
    config_path, codex, _ = _config(tmp_path)
    root = codex.parent / ".openclaw"
    _archive_source_paths(config_path, f'{{path = "{root}", kind = "openclaw_root"}}')
    config = load_config(config_path)
    init_backend(config)

    old = datetime(2026, 8, 1, tzinfo=UTC)
    cold_cfg = root / "openclaw.json"
    cold_cfg.parent.mkdir(parents=True, exist_ok=True)
    cold_cfg.write_text('{"cold":true}\n', encoding="utf-8")
    os.utime(cold_cfg, (old.timestamp(), old.timestamp()))

    hot_log = root / "agents/main/sessions/live.jsonl"
    hot_log.parent.mkdir(parents=True, exist_ok=True)
    hot_log.write_text('{"hot":true}\n', encoding="utf-8")

    cold_db = root / "state/openclaw.sqlite"
    _create_openclaw_agent_db(cold_db, [("session-main", 1, '{"id":"m1"}', 1794200000000)])
    os.utime(cold_db, (old.timestamp(), old.timestamp()))

    built = build_snapshot(config, machine_id="machine-test")
    payload = built.staging_root / built.manifests[0].source.source_id / "payload"
    assert (payload / "openclaw.json").samefile(cold_cfg)
    assert not (payload / "agents/main/sessions/live.jsonl").samefile(hot_log)
    assert not (payload / "state/openclaw.sqlite").samefile(cold_db)

    cold_cfg.write_text('{"cold":"mutated"}\n', encoding="utf-8")
    with pytest.raises(ValueError, match="staged file checksum mismatch"):
        publish_snapshot(config, built.staging_root)
    assert not query_catalog(config, client="openclaw")


def test_openclaw_due_only_initial_coverage_and_prune_skip(tmp_path: Path, monkeypatch) -> None:
    config_path, codex, _ = _config(tmp_path)
    root = codex.parent / ".openclaw"
    _archive_source_paths(config_path, f'{{path = "{root}", kind = "openclaw_root", label = "openclaw"}}')
    config = load_config(config_path)
    init_backend(config)
    machine_id = _current_machine_id(config)

    db = root / "state/openclaw.sqlite"
    _create_openclaw_agent_db(db, [("session-main", 1, '{"id":"m1"}', 1794200000000)])
    cfg = root / "openclaw.json"
    cfg.write_text("{}\n", encoding="utf-8")
    assert archive_ops._has_uncovered_archived_sessions(config, machine_id)

    first = archive_cycle(config, due_only=True, deep=True)
    assert first.status == "verified"

    (root / "extra.json").write_text('{"after":1}\n', encoding="utf-8")
    assert archive_cycle(config, due_only=True, deep=True).status == "not_due"

    config.paths.import_root.mkdir(parents=True, exist_ok=True)
    assert mirror_stable_layer(config).status == "verified"
    plan = build_prune_plan(config, now=datetime(2026, 9, 20, tzinfo=UTC), preview_runner=_preview)
    assert not plan.entries
    assert plan.skipped["client_archive_only"] == 3

    manifest_path = next((config.archive.root / "snapshots").rglob("manifest.json"))
    manifest_path.write_text(
        manifest_path.read_text(encoding="utf-8").replace("openclaw.json", "openclaw-tampered.json"),
        encoding="utf-8",
    )
    corrupt_due = archive_cycle(config, due_only=True, deep=True)
    assert corrupt_due.status == "failed"
    assert corrupt_due.reason == "archive_admission_failed"
    assert "latest archive snapshot is not deeply verified" in (corrupt_due.error or "")


def test_archive_cycle_deep_runs_repo_check_when_last_source_is_empty(tmp_path: Path) -> None:
    config_path, codex, _ = _config(tmp_path)
    root_a = codex.parent / ".gemini/antigravity-alpha"
    root_b = codex.parent / ".gemini/antigravity-beta"
    root_a.mkdir(parents=True)
    root_b.mkdir(parents=True)
    _archive_source_paths(
        config_path,
        f'{{path = "{root_a}", kind = "antigravity_root", label = "alpha"}}',
        f'{{path = "{root_b}", kind = "antigravity_root", label = "beta"}}',
    )
    config = load_config(config_path)
    init_backend(config)
    scan = scan_codex_sources(config)
    assert len(scan.sources) == 2
    first_root = Path(scan.sources[0].source.root_path)
    _antigravity_session(first_root, "nonempty-session", datetime(2026, 8, 1, tzinfo=UTC))

    cycle = archive_cycle(config, due_only=False, deep=True)
    assert cycle.status == "verified"
    assert len(cycle.verifications) == 2
    assert cycle.verifications[-1]["restic_snapshot_id"] is None
    repo_checks = [row["repo_check"] for row in cycle.verifications if row.get("repo_check") is not None]
    assert len(repo_checks) == 1
    assert repo_checks[0]["ok"] is True


def test_archive_pull_staging_dry_run_and_no_matches(tmp_path: Path, capsys) -> None:
    config_path, codex, _ = _config(tmp_path)
    openclaw_root = codex.parent / ".openclaw"
    _archive_source_paths(config_path, f'{{path = "{openclaw_root}", kind = "openclaw_root", label = "openclaw"}}')
    config = load_config(config_path)
    init_backend(config)

    db_path = openclaw_root / "agents/main/agent/openclaw-agent.sqlite"
    _create_openclaw_agent_db(db_path, [("session-main", 1, '{"type":"message","id":"m1"}', 1794200000000)])
    assert archive_cycle(config, due_only=False, deep=True).status == "verified"

    args = ["--config", str(config_path), "archive"]
    empty_dir = tmp_path / "pull-empty"
    assert main([*args, "pull", "--destination", str(empty_dir), "--client", "codex", "--json"]) == 2
    assert json.loads(capsys.readouterr().out)["status"] == "no_matches"
    assert not empty_dir.exists()

    staging = tmp_path / "pull-staging"
    assert main([
        *args, "pull", "--destination", str(staging), "--client", "openclaw",
        "--session-id", "agent:main", "--dry-run", "--json",
    ]) == 0
    planned = json.loads(capsys.readouterr().out)
    assert planned["status"] == "planned"
    assert planned["mode"] == "staging"
    assert planned["dry_run"] is True
    assert planned["file_count"] == 1
    assert not staging.exists()

    assert main([
        *args, "pull", "--destination", str(staging), "--client", "openclaw",
        "--session-id", "agent:main", "--json",
    ]) == 0
    restored = json.loads(capsys.readouterr().out)
    assert restored["status"] == "verified"
    assert restored["mode"] == "staging"
    assert restored["sqlite_verified_files"] == 1
    assert (staging / ".openclaw/agents/main/agent/openclaw-agent.sqlite").is_file()


def test_archive_pull_in_place_recalls_codex_antigravity_and_claude_safely(tmp_path: Path, capsys) -> None:
    config_path, codex, _ = _config(tmp_path)
    home = codex.parent
    ag_root = home / ".gemini/antigravity"
    ag_root.mkdir(parents=True)
    claude_root = home / ".claude/projects"
    claude_root.mkdir(parents=True)
    _archive_source_paths(
        config_path,
        json.dumps(str(codex)),
        f'{{path = "{ag_root}", kind = "antigravity_root", label = "antigravity"}}',
        f'{{path = "{claude_root}", kind = "claude_code", label = "claude"}}',
    )
    config = load_config(config_path)
    init_backend(config)

    live_codex = codex / "sessions/2026/08/19/codex-s1.jsonl"
    _write_session(live_codex, "codex-s1", "turn one")
    index_path = codex / "session_index.jsonl"
    index_path.write_text('{"id":"codex-s1","thread_name":"keep local"}\n', encoding="utf-8")
    assert archive_cycle(config, due_only=False, deep=True).status == "verified"

    archived_codex = codex / "archived_sessions/codex-s1.jsonl"
    shutil.copy2(live_codex, archived_codex)
    expected_codex_bytes = archived_codex.read_bytes()
    old = datetime(2026, 8, 1, tzinfo=UTC)
    conv, transcript, artifact = _antigravity_session(ag_root, "ag-old", old)
    expected_ag = {
        p: p.read_bytes() for p in (conv, transcript, artifact)
    }
    claude_file = claude_root / "claude-old.jsonl"
    claude_file.write_text(json.dumps({"timestamp": old.isoformat()}) + "\n", encoding="utf-8")
    expected_claude_bytes = claude_file.read_bytes()
    assert archive_cycle(config, due_only=False, deep=True).status == "verified"

    # Simulate cold pruning of local session files while session_index.jsonl stays local.
    live_codex.unlink()
    archived_codex.unlink()
    for p in (conv, transcript, artifact):
        p.unlink()
    claude_file.unlink()

    args = ["--config", str(config_path), "archive"]
    assert main([*args, "pull", "--in-place", "--client", "codex", "--session-id", "codex-s1", "--dry-run", "--json"]) == 0
    codex_plan = json.loads(capsys.readouterr().out)
    assert codex_plan["status"] == "planned"
    assert codex_plan["file_count"] == 1
    assert codex_plan["skipped_non_archived_files"] == 1
    assert not archived_codex.exists()

    assert main([*args, "pull", "--in-place", "--client", "codex", "--session-id", "codex-s1", "--json"]) == 0
    codex_res = json.loads(capsys.readouterr().out)
    assert codex_res["status"] == "verified"
    assert codex_res["mode"] == "in_place"
    assert codex_res["restored_files"] == 1
    assert codex_res["skipped_non_archived_files"] == 1
    assert archived_codex.read_bytes() == expected_codex_bytes
    assert not live_codex.exists()

    assert main([*args, "pull", "--in-place", "--client", "antigravity", "--session-id", "ag-old", "--json"]) == 0
    ag_res = json.loads(capsys.readouterr().out)
    assert ag_res["status"] == "verified"
    assert ag_res["restored_files"] == 3
    for p, content in expected_ag.items():
        assert p.read_bytes() == content

    assert main([*args, "pull", "--in-place", "--client", "claude", "--session-id", "claude-old", "--json"]) == 0
    claude_res = json.loads(capsys.readouterr().out)
    assert claude_res["status"] == "verified"
    assert claude_res["restored_files"] == 1
    assert claude_file.read_bytes() == expected_claude_bytes


def test_archive_pull_in_place_fail_closed_boundaries(tmp_path: Path) -> None:
    config_path, codex, _ = _config(tmp_path)
    home = codex.parent
    ag_root = home / ".gemini/antigravity"
    openclaw_root = home / ".openclaw"
    _archive_source_paths(
        config_path,
        json.dumps(str(codex)),
        f'{{path = "{ag_root}", kind = "antigravity_root", label = "antigravity"}}',
        f'{{path = "{openclaw_root}", kind = "openclaw_root", label = "openclaw"}}',
    )
    config = load_config(config_path)
    init_backend(config)

    live_only = codex / "sessions/2026/08/19/live-only.jsonl"
    _write_session(live_only, "live-only", "never archived")
    archived_codex = codex / "archived_sessions/present.jsonl"
    _write_session(archived_codex, "present-id", "still present locally")
    old = datetime(2026, 8, 1, tzinfo=UTC)
    conv, transcript, artifact = _antigravity_session(ag_root, "ag-link", old)
    openclaw_cfg = openclaw_root / "openclaw.json"
    openclaw_cfg.parent.mkdir(parents=True)
    openclaw_cfg.write_text("{}\n", encoding="utf-8")
    assert archive_cycle(config, due_only=False, deep=True).status == "verified"

    with pytest.raises(ValueError, match="in-place restore is only supported"):
        pull_archive(config, in_place=True, client="openclaw", session_id="openclaw:root")
    with pytest.raises(ValueError, match="in-place restore is only supported"):
        pull_archive(config, in_place=True, client="all", session_id="present-id")
    with pytest.raises(ValueError, match="in-place restore is only supported"):
        pull_archive(config, in_place=True, client="files", session_id="x")
    with pytest.raises(ValueError, match="requires --session-id"):
        pull_archive(config, in_place=True, client="codex")
    with pytest.raises(ValueError, match="collision_policy='error'"):
        pull_archive(config, in_place=True, client="codex", session_id="present-id", collision_policy="overwrite")
    with pytest.raises(ValueError, match="current machine"):
        pull_archive(config, in_place=True, client="codex", session_id="present-id", machine_id="other-machine")
    with pytest.raises(ValueError, match="no archived_sessions member found"):
        pull_archive(config, in_place=True, client="codex", session_id="live-only")

    with pytest.raises(FileExistsError):
        pull_archive(config, in_place=True, client="codex", session_id="present-id")
    assert "still present locally" in archived_codex.read_text(encoding="utf-8")

    # Symlink parent along target path must fail closed even after local files are pruned.
    for p in (conv, transcript, artifact):
        p.unlink()
    outside = tmp_path / "outside"
    outside.mkdir()
    convs = ag_root / "conversations"
    shutil.rmtree(convs)
    convs.symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink path is excluded"):
        pull_archive(config, in_place=True, client="antigravity", session_id="ag-link")
