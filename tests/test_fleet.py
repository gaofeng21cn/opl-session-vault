from __future__ import annotations

import json
from pathlib import Path
import threading
import time

import pytest

from agent_session_vault.config import load_config
from agent_session_vault.fleet import (
    FleetNode,
    FleetSyncResult,
    discover_fleet_nodes,
    fleet_local_bundle_dir,
    sync_fleet,
)
from agent_session_vault.projection import ProjectionBundle, fleet_projection_request


def _config(tmp_path: Path):
    home = tmp_path / "home"
    home.mkdir()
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
    return load_config(config_path)


def _bundle(node_id: str, root: Path) -> ProjectionBundle:
    return ProjectionBundle(
        machine_name=node_id,
        snapshot_id=f"{node_id}-snapshot",
        bundle_dir=root,
        manifest_path=root / "manifest.json",
        bundle_path=root / "payload.tar.zst",
        roots_manifest_path=root / "roots-manifest.json",
        inventory_path=root / "inventory.json",
        bundle_bytes=123,
    )


def test_fleet_projection_request_is_self_contained_and_predictable() -> None:
    script, artifact_path = fleet_projection_request(
        "node-a",
        snapshot_id="node-a-snapshot",
        base_snapshot_id="node-a-previous",
    )
    compile(script, "<fleet-projection>", "exec")
    assert "ASV_REQUEST_B64" in script
    assert artifact_path == (
        ".local/state/agent-session-vault/fleet-jobs/"
        "projection/node-a/node-a-snapshot"
    )


def test_fleet_bundle_path_uses_node_identity(tmp_path: Path) -> None:
    config = _config(tmp_path)
    assert fleet_local_bundle_dir(config, "node-a", "snapshot") == (
        config.config_path.parent / "fleet-bundles" / "projection" / "node-a" / "snapshot"
    )


def test_discover_fleet_nodes_uses_controller_and_approved_nodes(monkeypatch) -> None:
    payload = {
        "controller": "node-controller",
        "nodes": [
            {"node_id": "node-controller", "policy": {"approved": True}},
            {"node_id": "node-a", "policy": {"approved": True}},
            {"node_id": "node-disabled", "policy": {"approved": False}},
        ],
    }

    class Completed:
        returncode = 0
        stdout = json.dumps(payload)
        stderr = ""

    monkeypatch.setattr("agent_session_vault.fleet.subprocess.run", lambda *args, **kwargs: Completed())
    nodes = discover_fleet_nodes("opl-fleet", instance=Path("/instance"))
    assert nodes == [
        FleetNode(node_id="node-controller", local=True),
        FleetNode(node_id="node-a", local=False),
    ]


def test_discover_fleet_nodes_fails_closed_when_controller_is_missing(monkeypatch) -> None:
    class Completed:
        returncode = 0
        stdout = json.dumps({"nodes": []})
        stderr = ""

    monkeypatch.setattr("agent_session_vault.fleet.subprocess.run", lambda *args, **kwargs: Completed())
    with pytest.raises(RuntimeError, match="missing controller"):
        discover_fleet_nodes("opl-fleet", instance=Path("/instance"))


def test_sync_fleet_runs_remote_nodes_concurrently_and_preserves_order(tmp_path: Path, monkeypatch) -> None:
    config = _config(tmp_path)
    nodes = [
        FleetNode(node_id="controller", local=True),
        FleetNode(node_id="node-a", local=False),
        FleetNode(node_id="node-b", local=False),
    ]
    monkeypatch.setattr("agent_session_vault.fleet.discover_fleet_nodes", lambda *args, **kwargs: nodes)
    active = 0
    maximum = 0
    lock = threading.Lock()

    def fake_sync(config, node_id, **kwargs):
        nonlocal active, maximum
        with lock:
            active += 1
            maximum = max(maximum, active)
        time.sleep(0.05)
        with lock:
            active -= 1
        return FleetSyncResult(
            node_id=node_id,
            import_name=node_id,
            status="synced",
            payload={"status": "completed"},
            bundle=_bundle(node_id, tmp_path / node_id),
        )

    monkeypatch.setattr("agent_session_vault.fleet.sync_fleet_node", fake_sync)
    result = sync_fleet(
        config,
        fleet_command="opl-fleet",
        instance=None,
        timeout_seconds=60,
    )
    assert maximum == 2
    assert [item.node_id for item in result.results] == ["controller", "node-a", "node-b"]
    assert [item.import_name for item in result.results] == ["controller", "node-a", "node-b"]
    assert [item.status for item in result.results] == ["local_projection", "synced", "synced"]


def test_sync_fleet_node_uses_ssh_fallback_when_skipped_for_drift(tmp_path: Path, monkeypatch) -> None:
    from agent_session_vault.fleet import sync_fleet_node

    config = _config(tmp_path)
    skipped_payload = {
        "status": "skipped",
        "node_id": "node-a",
        "admission": {
            "approved": True,
            "availability": "online",
            "failures": ["node_not_current", "inventory_not_fresh"],
            "ssh": {"configured": True, "reachable": True},
        },
    }
    monkeypatch.setattr("agent_session_vault.fleet._run_json", lambda *args, **kwargs: skipped_payload)
    monkeypatch.setattr(
        "agent_session_vault.fleet._run_ssh_projection_fallback",
        lambda targets, script, dest, timeout_seconds: {
            "transport": "ssh_readonly_fallback",
            "ssh_target": targets[0],
        },
    )
    monkeypatch.setattr(
        "agent_session_vault.fleet.import_machine_projection",
        lambda cfg, node_id, bundle_dir, import_name=None: _bundle(node_id, bundle_dir),
    )

    res = sync_fleet_node(
        config,
        "node-a",
        fleet_command="opl-fleet",
        instance=None,
        timeout_seconds=30,
    )
    assert res.status == "synced"
    assert res.payload["ssh_fallback"]["transport"] == "ssh_readonly_fallback"


def test_run_json_accepts_exit_code_one_with_valid_json_object(monkeypatch) -> None:
    from agent_session_vault.fleet import _run_json

    skipped_payload = {
        "status": "skipped",
        "node_id": "gaofeng-mbp-m1max",
        "admission": {"approved": True, "availability": "offline_expected"},
    }

    class Completed:
        returncode = 1
        stdout = json.dumps(skipped_payload)
        stderr = ""

    monkeypatch.setattr("agent_session_vault.fleet.subprocess.run", lambda *args, **kwargs: Completed())
    assert _run_json(["opl-fleet", "data-job", "run", "gaofeng-mbp-m1max"], timeout_seconds=10) == skipped_payload


@pytest.mark.parametrize(
    "bad_dir",
    [
        "",
        "relative/path",
        "/tmp/../etc",
        "/tmp/bad\x00dir",
        "/tmp/bad\ndir",
    ],
)
def test_validate_remote_bundle_dir_rejects_unsafe_paths(bad_dir: str) -> None:
    from agent_session_vault.fleet import _validate_remote_bundle_dir

    with pytest.raises(RuntimeError, match="bundle_dir"):
        _validate_remote_bundle_dir(bad_dir, "node-a")


def test_ssh_fallback_quotes_cmd_subst_and_drains_large_stderr(tmp_path: Path, monkeypatch) -> None:
    import os
    import sys
    from agent_session_vault.fleet import _run_ssh_projection_fallback

    marker = tmp_path / "pwned_marker"
    remote_dir = tmp_path / f"bundle-$(touch {marker})"
    remote_dir.mkdir(parents=True)
    (remote_dir / "hello.txt").write_text("safe-payload\n", encoding="utf-8")

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_ssh = fake_bin / "ssh"
    fake_ssh.write_text(
        f"""#!{sys.executable}
import json, subprocess, sys
cmd = sys.argv[-1]
if "sys.version_info" in cmd:
    print("3")
    sys.exit(0)
if cmd == "python3 -":
    print(json.dumps({{"bundle_dir": {str(remote_dir)!r}}}))
    sys.exit(0)
# Write 128 KiB to stderr (2x typical 64 KiB pipe capacity) before streaming tar to stdout.
sys.stderr.buffer.write(b"W" * 131072 + b"\\n")
sys.stderr.buffer.flush()
rc = subprocess.call(["/bin/sh", "-c", cmd])
sys.exit(rc)
""",
        encoding="utf-8",
    )
    fake_ssh.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_bin}:{os.environ.get('PATH', '')}")

    local_dest = tmp_path / "fetched"
    result = _run_ssh_projection_fallback(
        ["fake-host"],
        "print('noop')",
        local_dest,
        timeout_seconds=15,
    )
    assert result is not None
    assert result["transport"] == "ssh_readonly_fallback"
    assert not marker.exists()
    assert (local_dest / "hello.txt").read_text(encoding="utf-8") == "safe-payload\n"


def test_ssh_fallback_terminates_and_reaps_timed_out_child(tmp_path: Path, monkeypatch) -> None:
    import os
    import subprocess
    import sys
    from agent_session_vault.fleet import _run_ssh_projection_fallback

    pid_file = tmp_path / "child.pid"
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_ssh = fake_bin / "ssh"
    fake_ssh.write_text(
        f"""#!{sys.executable}
import json, os, signal, sys, time
cmd = sys.argv[-1]
if "sys.version_info" in cmd:
    print("3")
    sys.exit(0)
if cmd == "python3 -":
    print(json.dumps({{"bundle_dir": "/tmp/fake-remote-bundle"}}))
    sys.exit(0)
open({str(pid_file)!r}, "w").write(str(os.getpid()))
signal.signal(signal.SIGTERM, signal.SIG_IGN)
time.sleep(30)
""",
        encoding="utf-8",
    )
    fake_ssh.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_bin}:{os.environ.get('PATH', '')}")

    local_dest = tmp_path / "timeout-dest"
    with pytest.raises(subprocess.TimeoutExpired):
        _run_ssh_projection_fallback(
            ["fake-host"],
            "print('noop')",
            local_dest,
            timeout_seconds=1,
        )
    assert not local_dest.exists()
    assert pid_file.is_file()
    child_pid = int(pid_file.read_text().strip())
    with pytest.raises(ProcessLookupError):
        os.kill(child_pid, 0)

