from __future__ import annotations

import fcntl
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from agent_session_vault import daily_ops
from agent_session_vault.cli import main
from agent_session_vault.config import load_config
from agent_session_vault.daily_ops import CommandResult, DailyTokscaleResult, run_daily_tokscale
from agent_session_vault.fleet import FleetNode, FleetSyncResult, FleetSyncSummary
from agent_session_vault.projection import ProjectionBundle


HELP_OUTPUT = """Submit usage data

Options:
  -c, --client <CLIENTS>  Filter by client(s)
      --dry-run           Show what would be submitted
"""

STATS_OUTPUT = """Tokscale - Submit Usage Data

Data to submit:
  Date range: 2026-01-13 to 2026-07-14
  Active days: 159
  Total tokens: 225,000,000,001
  Total cost: $193600.25
  Clients: codex, gemini, openclaw, antigravity, zcode
  Models: 14 models
"""


def _write_config(tmp_path: Path) -> Path:
    home = tmp_path / "home"
    session = home / ".codex" / "sessions" / "local.jsonl"
    session.parent.mkdir(parents=True)
    session.write_text('{"type":"event_msg","payload":{"type":"token_count","total":1}}\n', encoding="utf-8")
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        f"""
[paths]
home = "{home}"
import_root = "{tmp_path / 'imports'}"
projection_home = "{tmp_path / 'projection-home'}"
local_workspace_extras = "{tmp_path / 'extras'}"
stable_root = "{tmp_path / 'stable'}"

[archive]
root = "{tmp_path / 'archive'}"
""".strip()
        + "\n",
        encoding="utf-8",
    )
    return config_path


def _bundle(tmp_path: Path) -> ProjectionBundle:
    bundle_dir = tmp_path / "bundle"
    return ProjectionBundle(
        machine_name="node-a",
        snapshot_id="node-a-snapshot",
        bundle_dir=bundle_dir,
        manifest_path=bundle_dir / "manifest.json",
        bundle_path=bundle_dir / "payload.tar.zst",
        roots_manifest_path=bundle_dir / "roots-manifest.json",
        inventory_path=bundle_dir / "inventory.json",
        bundle_bytes=1234,
        mode="projection_delta",
        base_snapshot_id="node-a-previous",
        state_status="incremental",
        files_seen=12,
        files_projected=2,
        files_reused=10,
    )


def _install_fleet_fake(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, *, create_remote_root: bool = True) -> None:
    if create_remote_root:
        (tmp_path / "imports" / "node-a" / ".raw" / "codex").mkdir(parents=True)
    summary = FleetSyncSummary(
        nodes=(FleetNode(node_id="controller", local=True), FleetNode(node_id="node-a", local=False)),
        results=(
            FleetSyncResult(
                node_id="controller",
                import_name="controller",
                status="local_projection",
                payload={},
                bundle=None,
            ),
            FleetSyncResult(
                node_id="node-a",
                import_name="node-a",
                status="synced",
                payload={"status": "completed"},
                bundle=_bundle(tmp_path),
            ),
        ),
    )
    monkeypatch.setattr("agent_session_vault.daily_ops.sync_fleet", lambda *args, **kwargs: summary)


def _install_command_fake(
    monkeypatch: pytest.MonkeyPatch, calls: list[list[str]], *, submit_warning: str = "",
) -> None:
    def fake_run(
        command: list[str],
        *,
        env: dict[str, str] | None,
        log_path: Path,
        timeout_seconds: float | None,
        on_pid,
    ) -> CommandResult:
        calls.append(command)
        if command[:3] == ["npm", "view", "tokscale"]:
            output = "4.5.2\n"
        elif "antigravity" in command:
            output = "Antigravity sync\ndetected connections: 0\ncached sessions after sync: 0\n"
        elif "--help" in command:
            output = HELP_OUTPUT
        elif "--dry-run" in command:
            output = STATS_OUTPUT + "\nDry run - not submitting data.\n"
        else:
            output = submit_warning + STATS_OUTPUT + "\nSuccessfully submitted!\nView your profile: https://tokscale.ai/u/test\n"
        log_path.write_text(output, encoding="utf-8")
        on_pid(4321)
        on_pid(None)
        return CommandResult(returncode=0, output=output, duration_seconds=0.1, pid=4321)

    monkeypatch.setattr("agent_session_vault.daily_ops._run_logged_command", fake_run)


def _write_cached_contract(run_root: Path) -> None:
    run_root.mkdir(parents=True, exist_ok=True)
    (run_root / "submit-contract.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "tokscale_version": "4.5.2",
                "clients": list(daily_ops.DEFAULT_CLIENTS),
                "client_args": ["-c", ",".join(daily_ops.DEFAULT_CLIENTS)],
                "dry_run": True,
                "verified_at": "2026-07-14T00:00:00+00:00",
            }
        )
        + "\n",
        encoding="utf-8",
    )


def test_daily_tokscale_cached_contract_runs_one_submit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config = load_config(_write_config(tmp_path))
    run_root = tmp_path / "ops"
    calls: list[list[str]] = []
    _write_cached_contract(run_root)
    _install_fleet_fake(monkeypatch, tmp_path)
    _install_command_fake(monkeypatch, calls)

    result = run_daily_tokscale(config, run_root=run_root)

    assert result.exit_code == 0
    assert result.payload["status"] == "confirmed"
    assert result.payload["machine_source"] == "fleet"
    assert result.payload["projection_env"]["status"] == "valid"
    assert result.payload["source_sync"]["antigravity"]["status"] == "skipped_unavailable"
    assert result.payload["tokscale"]["contract_checked"] is False
    submit_calls = [command for command in calls if "submit" in command]
    assert len(submit_calls) == 1
    assert "--dry-run" not in submit_calls[0]
    assert calls[0][:3] == ["npm", "view", "tokscale"]
    assert "antigravity" in calls[1]
    assert Path(result.payload["receipt_path"]).is_file()


def test_daily_tokscale_new_version_checks_help_and_preview(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config = load_config(_write_config(tmp_path))
    calls: list[list[str]] = []
    _install_fleet_fake(monkeypatch, tmp_path)
    _install_command_fake(monkeypatch, calls)

    result = run_daily_tokscale(config, run_root=tmp_path / "ops")

    assert result.exit_code == 0
    assert result.payload["tokscale"]["contract_checked"] is True
    assert result.payload["tokscale"]["preview_ran"] is True
    assert any("--help" in command for command in calls)
    assert any("--dry-run" in command for command in calls)


def test_daily_tokscale_reports_local_estimate_alongside_one_submit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = load_config(_write_config(tmp_path))
    sessions = config.paths.home / ".codex" / "sessions"
    activity = '{"type":"event_msg","payload":{"type":"agent_message"}}\n'
    measured = (
        '{"type":"event_msg","payload":{"type":"token_count",'
        '"info":{"last_token_usage":{"input_tokens":600,"output_tokens":400}}}}\n'
    )
    for i in range(25):
        (sessions / f"recorded-{i}.jsonl").write_text(activity + measured, encoding="utf-8")
    (sessions / "unmetered.jsonl").write_text(activity, encoding="utf-8")
    run_root = tmp_path / "ops"
    calls: list[list[str]] = []
    _write_cached_contract(run_root)
    _install_fleet_fake(monkeypatch, tmp_path)
    _install_command_fake(
        monkeypatch, calls,
        submit_warning="Warning: 1 of 27 inspected rollout files contain Codex activity but no supported usage records.\n",
    )

    result = run_daily_tokscale(config, run_root=run_root)
    receipt = json.loads(Path(result.payload["receipt_path"]).read_text(encoding="utf-8"))

    assert result.exit_code == 0
    assert receipt["tokscale"]["statistics"]["total_tokens"] == 225_000_000_001
    assert receipt["local_usage_estimate"]["estimated_missing_tokens"] == 1_000
    assert receipt["local_usage_estimate"]["combined_token_estimate"] == 225_000_001_001
    assert len([command for command in calls if "submit" in command]) == 1


def test_daily_tokscale_repairs_stale_antigravity_once_before_single_submit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = load_config(_write_config(tmp_path))
    run_root = tmp_path / "ops"
    _write_cached_contract(run_root)
    _install_fleet_fake(monkeypatch, tmp_path)
    calls: list[list[str]] = []
    antigravity_attempts = 0

    def fake_run(command, *, env, log_path, timeout_seconds, on_pid):
        nonlocal antigravity_attempts
        calls.append(command)
        if command[:3] == ["npm", "view", "tokscale"]:
            output = "4.5.2\n"
        elif "antigravity" in command:
            antigravity_attempts += 1
            output = (
                "Warning: failed to fetch Antigravity metadata for session tempmediaStorage: "
                "trajectory not found\n"
                if antigravity_attempts == 1
                else "Antigravity sync\ndetected connections: 1\n"
            )
        else:
            output = STATS_OUTPUT + "\nSuccessfully submitted!\nView your profile: https://tokscale.ai/u/test\n"
        log_path.write_text(output, encoding="utf-8")
        return CommandResult(returncode=0, output=output, duration_seconds=0.1, pid=4321)

    monkeypatch.setattr("agent_session_vault.daily_ops._run_logged_command", fake_run)
    monkeypatch.setattr(
        "agent_session_vault.daily_ops.repair_stale_sessions",
        lambda home, output: {"status": "applied"} if "trajectory not found" in output else {"status": "not_needed"},
    )

    result = run_daily_tokscale(config, run_root=run_root)

    assert result.exit_code == 0
    assert antigravity_attempts == 2
    assert len([command for command in calls if "submit" in command]) == 1
    assert result.payload["source_sync"]["antigravity"]["attempts"][-1]["log"].endswith(
        "antigravity-sync-retry.log"
    )


def test_daily_tokscale_preserves_submit_when_stable_mirror_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = load_config(_write_config(tmp_path))
    run_root = tmp_path / "ops"
    calls: list[list[str]] = []
    _write_cached_contract(run_root)
    _install_fleet_fake(monkeypatch, tmp_path)
    _install_command_fake(monkeypatch, calls)
    monkeypatch.setattr(
        "agent_session_vault.daily_ops.mirror_stable_layer",
        lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("stable root unavailable")),
    )

    result = run_daily_tokscale(config, run_root=run_root, mirror_stable=True)

    assert result.exit_code == 0
    assert result.payload["status"] == "confirmed"
    assert result.payload["stable_mirror"]["status"] == "failed"
    assert result.payload["warnings"] == ["stable_mirror_failed"]


def test_daily_tokscale_mirrors_local_projection_when_fleet_discovery_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = load_config(_write_config(tmp_path))
    calls: list[list[str]] = []
    mirrors: list[bool] = []
    _install_command_fake(monkeypatch, calls)
    monkeypatch.setattr(
        "agent_session_vault.daily_ops.sync_fleet",
        lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("fleet state unavailable")),
    )

    def mirror(*args, **kwargs):
        mirrors.append(True)
        return SimpleNamespace(status="verified")

    monkeypatch.setattr("agent_session_vault.daily_ops.mirror_stable_layer", mirror)
    monkeypatch.setattr("agent_session_vault.daily_ops.stable_mirror_payload", lambda result: {"status": result.status})

    result = run_daily_tokscale(config, run_root=tmp_path / "ops", mirror_stable=True)

    assert result.exit_code == 1
    assert result.payload["status"] == "failed"
    assert result.payload["error"]["phase"] == "fleet_discovery"
    assert result.payload["stable_mirror"]["status"] == "verified"
    assert mirrors == [True]
    assert not any("submit" in command for command in calls)


@pytest.mark.parametrize("mirror_fails", [False, True])
@pytest.mark.parametrize("submit_error", [
    "Error: Failed to connect to server.\n  TLS unexpected EOF",
    "Error: Internal server error",
])
def test_unconfirmed_submit_still_mirrors_without_resubmitting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mirror_fails: bool, submit_error: str,
) -> None:
    config = load_config(_write_config(tmp_path))
    run_root = tmp_path / "ops"
    calls: list[list[str]] = []
    _write_cached_contract(run_root)
    _install_fleet_fake(monkeypatch, tmp_path)
    _install_command_fake(monkeypatch, calls)
    command_fake = daily_ops._run_logged_command

    def fail_submit(command, **kwargs):
        if "submit" in command:
            calls.append(command)
            output = STATS_OUTPUT + "\nWarning: unpriced usage\n\n  " + submit_error + "\n\n"
            kwargs["log_path"].write_text(output)
            return CommandResult(returncode=1, output=output, duration_seconds=0.1, pid=4321)
        return command_fake(command, **kwargs)

    mirrors = []

    def mirror(*args, **kwargs):
        mirrors.append(True)
        if mirror_fails:
            raise RuntimeError("stable root unavailable")
        return SimpleNamespace(status="verified")

    monkeypatch.setattr("agent_session_vault.daily_ops._run_logged_command", fail_submit)
    monkeypatch.setattr("agent_session_vault.daily_ops.mirror_stable_layer", mirror)
    monkeypatch.setattr("agent_session_vault.daily_ops.stable_mirror_payload", lambda result: {"status": result.status})

    result = run_daily_tokscale(config, run_root=run_root, mirror_stable=True)

    assert result.exit_code == 1
    assert result.payload["status"] == "unconfirmed"
    assert result.payload["error"]["phase"] == "submit"
    assert result.payload["tokscale"]["submit_exit_code"] == 1
    assert result.payload["tokscale"]["submit_error"] == submit_error
    assert submit_error in result.payload["error"]["message"]
    assert result.payload["stable_mirror"]["status"] == ("failed" if mirror_fails else "verified")
    assert mirrors == [True]
    assert len([command for command in calls if "submit" in command]) == 1
    receipt = json.loads(Path(result.payload["receipt_path"]).read_text())
    assert receipt["status"] == "unconfirmed"
    assert receipt["stable_mirror"] == result.payload["stable_mirror"]
    assert receipt["tokscale"]["submit_error"] == submit_error


def test_daily_tokscale_rejects_missing_synced_projection(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config = load_config(_write_config(tmp_path))
    calls: list[list[str]] = []
    _install_fleet_fake(monkeypatch, tmp_path, create_remote_root=False)
    _install_command_fake(monkeypatch, calls)

    result = run_daily_tokscale(config, run_root=tmp_path / "ops")

    assert result.exit_code == 1
    assert result.payload["error"]["phase"] == "projection_env"
    assert not any("submit" in command for command in calls)


def test_cli_daily_tokscale_passes_fleet_options(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    config_path = _write_config(tmp_path)
    captured: dict[str, object] = {}

    def fake_daily(config, **kwargs) -> DailyTokscaleResult:
        captured.update(kwargs)
        return DailyTokscaleResult(payload={"status": "confirmed"}, exit_code=0)

    monkeypatch.setattr("agent_session_vault.cli.run_daily_tokscale", fake_daily)
    exit_code = main(
        [
            "--config",
            str(config_path),
            "ops",
            "daily-tokscale",
            "--fleet-command",
            "opl-fleet-test",
            "--mirror-stable",
            "--json",
        ]
    )

    assert exit_code == 0
    assert captured["fleet_command"] == "opl-fleet-test"
    assert captured["mirror_stable"] is True
    assert json.loads(capsys.readouterr().out)["status"] == "confirmed"


def test_daily_tokscale_rejects_concurrent_run(tmp_path: Path) -> None:
    config = load_config(_write_config(tmp_path))
    run_root = tmp_path / "ops"
    run_root.mkdir()

    with (run_root / "run.lock").open("a+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = run_daily_tokscale(config, run_root=run_root)

    assert result.exit_code == 2
    assert result.payload["status"] == "already_running"



def test_daily_tokscale_upgrades_legacy_five_client_contract_and_parses_profile_totals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = load_config(_write_config(tmp_path))
    run_root = tmp_path / "ops"
    run_root.mkdir(parents=True, exist_ok=True)
    (run_root / "submit-contract.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "tokscale_version": "4.5.2",
                "clients": ["codex", "gemini", "openclaw", "antigravity", "zcode"],
                "client_args": ["-c", "codex,gemini,openclaw,antigravity,zcode"],
                "dry_run": True,
                "verified_at": "2026-07-14T00:00:00+00:00",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    calls: list[list[str]] = []
    _install_fleet_fake(monkeypatch, tmp_path)

    def fake_run(command, *, env, log_path, timeout_seconds, on_pid):
        calls.append(command)
        if command[:3] == ["npm", "view", "tokscale"]:
            output = "4.5.2\n"
        elif command[-2:] == ["antigravity", "sync"]:
            output = "Antigravity sync\ndetected connections: 0\n"
        elif "--help" in command:
            output = HELP_OUTPUT
        elif "--dry-run" in command:
            output = STATS_OUTPUT + "\nDry run - not submitting data.\n"
        else:
            output = (
                STATS_OUTPUT
                + "\nSuccessfully submitted!\n\n  Profile totals:\n    Submission ID: sub-123\n"
                + "    Total tokens: 892,123,456,789\n    Total cost: $565123.45\n    Active days: 339\n"
                + "  View your profile: https://tokscale.ai/u/test\n"
            )
        log_path.write_text(output, encoding="utf-8")
        return CommandResult(returncode=0, output=output, duration_seconds=0.1, pid=4321)

    monkeypatch.setattr("agent_session_vault.daily_ops._run_logged_command", fake_run)
    result = run_daily_tokscale(config, run_root=run_root)

    assert result.exit_code == 0
    assert result.payload["tokscale"]["contract_checked"] is True
    assert result.payload["tokscale"]["profile_totals"] == {
        "total_tokens": 892_123_456_789,
        "total_cost": "$565123.45",
        "active_days": 339,
        "submission_id": "sub-123",
    }
    final_submit = [c for c in calls if "submit" in c and "--help" not in c and "--dry-run" not in c]
    assert len(final_submit) == 1
    assert "antigravity-cli" in final_submit[0][-1]
    assert "antigravity-extension" in final_submit[0][-1]


def test_daily_tokscale_blocks_incomplete_antigravity_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = load_config(_write_config(tmp_path))
    run_root = tmp_path / "ops"
    _write_cached_contract(run_root)
    _install_fleet_fake(monkeypatch, tmp_path)
    calls: list[list[str]] = []
    _install_command_fake(
        monkeypatch,
        calls,
        submit_warning="Warnings:\n  - Preserved Antigravity sources together: No Antigravity token or cost changes were applied.\n",
    )

    result = run_daily_tokscale(config, run_root=run_root)

    assert result.exit_code == 1
    assert result.payload["status"] == "unconfirmed"
    assert "Antigravity generation incomplete" in str(result.payload["tokscale"]["submit_error"])
