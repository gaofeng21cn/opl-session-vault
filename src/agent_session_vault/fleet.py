from __future__ import annotations

from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
import json
from pathlib import Path, PurePosixPath
import shlex
import shutil
import subprocess
import tempfile
import threading

from .config import VaultConfig
from .projection import (
    ProjectionBundle,
    fleet_projection_request,
    import_machine_projection,
)


@dataclass(frozen=True)
class FleetNode:
    node_id: str
    local: bool


@dataclass(frozen=True)
class FleetSyncResult:
    node_id: str
    import_name: str
    status: str
    payload: dict[str, object]
    bundle: ProjectionBundle | None


@dataclass(frozen=True)
class FleetSyncSummary:
    nodes: tuple[FleetNode, ...]
    results: tuple[FleetSyncResult, ...]


def _run_json(command: list[str], *, timeout_seconds: float) -> dict[str, object]:
    completed = subprocess.run(
        command,
        text=True,
        capture_output=True,
        timeout=timeout_seconds,
        check=False,
    )
    text = completed.stdout.strip()
    if not text:
        raise RuntimeError(completed.stderr.strip() or f"command returned exit {completed.returncode}")
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"command did not return JSON: {text[-500:]}") from exc
    if not isinstance(payload, dict):
        raise RuntimeError("command JSON must be an object")
    if completed.returncode not in {0, 1, 2}:
        raise RuntimeError(completed.stderr.strip() or f"command returned exit {completed.returncode}")
    return payload


def discover_fleet_nodes(
    fleet_command: str,
    *,
    instance: Path | None,
    timeout_seconds: float = 60,
) -> list[FleetNode]:
    command = [fleet_command]
    if instance is not None:
        command.extend(["--instance", str(instance)])
    command.extend(["nodes", "--json"])
    payload = _run_json(command, timeout_seconds=timeout_seconds)
    entries = payload.get("nodes")
    if not isinstance(entries, list):
        raise RuntimeError("Fleet nodes payload is missing nodes")
    controller = payload.get("controller")
    if not isinstance(controller, str) or not controller:
        raise RuntimeError("Fleet nodes payload is missing controller")
    nodes: list[FleetNode] = []
    for entry in entries:
        if not isinstance(entry, dict) or not isinstance(entry.get("node_id"), str):
            continue
        policy = entry.get("policy") or {}
        if not isinstance(policy, dict) or policy.get("approved") is not True:
            continue
        route_local = entry.get("node_id") == controller
        nodes.append(FleetNode(node_id=str(entry["node_id"]), local=route_local))
    return nodes


def _snapshot_id(node_id: str) -> str:
    return f"{node_id}-{datetime.now(UTC).strftime('%Y%m%dT%H%M%S%fZ')}"


def fleet_local_bundle_dir(config: VaultConfig, node_id: str, snapshot_id: str) -> Path:
    return config.config_path.parent / "fleet-bundles" / "projection" / node_id / snapshot_id


def _base_snapshot_id(config: VaultConfig, import_name: str) -> str | None:
    state_path = config.paths.import_root / import_name / ".projection-state.json"
    if not state_path.is_file():
        return None
    try:
        payload = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    snapshot_id = payload.get("current_snapshot_id") if isinstance(payload, dict) else None
    return snapshot_id if isinstance(snapshot_id, str) and snapshot_id else None



def _resolve_fleet_ssh_targets(config: VaultConfig, node_id: str) -> list[str]:
    candidates: list[str] = []
    routes_path = config.paths.home / ".config" / "opl-flow" / "fleet" / "routes.json"
    if routes_path.is_file():
        try:
            payload = json.loads(routes_path.read_text(encoding="utf-8"))
            route = (payload.get("routes") or {}).get(node_id)
            if isinstance(route, dict):
                for key in ("lan_ssh", "ssh", "lan_host", "tailscale_host"):
                    val = route.get(key)
                    if isinstance(val, str) and val.strip() and val.strip() not in candidates:
                        candidates.append(val.strip())
        except (OSError, json.JSONDecodeError):
            pass
    if node_id not in candidates:
        candidates.append(node_id)
    return candidates


def _should_attempt_ssh_projection_fallback(payload: dict[str, object]) -> bool:
    if str(payload.get("status") or "") != "skipped":
        return False
    admission = payload.get("admission")
    if not isinstance(admission, dict) or admission.get("approved") is not True:
        return False
    return True


def _validate_remote_bundle_dir(remote_bundle_dir: object, chosen_host: str) -> str:
    if not isinstance(remote_bundle_dir, str) or not remote_bundle_dir:
        raise RuntimeError(f"remote SSH projection receipt missing bundle_dir on {chosen_host}")
    if any(ch in remote_bundle_dir for ch in ("\x00", "\n", "\r")):
        raise RuntimeError(f"remote SSH projection receipt has invalid bundle_dir on {chosen_host}")
    parsed = PurePosixPath(remote_bundle_dir)
    if not parsed.is_absolute() or ".." in parsed.parts:
        raise RuntimeError(f"remote SSH projection receipt bundle_dir must be a safe absolute path on {chosen_host}")
    return remote_bundle_dir


def _drain_stderr_pipe(pipe, sink: bytearray, *, max_bytes: int = 65536) -> None:
    try:
        while True:
            chunk = pipe.read(8192)
            if not chunk:
                break
            sink.extend(chunk)
            if len(sink) > max_bytes:
                del sink[:-max_bytes]
    finally:
        pipe.close()


def _run_ssh_projection_fallback(
    ssh_targets: list[str],
    script: str,
    local_bundle_dir: Path,
    *,
    timeout_seconds: float,
) -> dict[str, object] | None:
    ssh_base = [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=4",
        "-o",
        "ConnectionAttempts=1",
    ]
    chosen_host: str | None = None
    for target in ssh_targets:
        try:
            probe = subprocess.run(
                [*ssh_base, target, "python3 -c 'import sys; print(sys.version_info[0])'"],
                text=True,
                capture_output=True,
                timeout=6,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            continue
        if probe.returncode == 0 and probe.stdout.strip() == "3":
            chosen_host = target
            break
    if chosen_host is None:
        return None

    export_run = subprocess.run(
        [*ssh_base, chosen_host, "python3 -"],
        input=script,
        text=True,
        capture_output=True,
        timeout=timeout_seconds,
        check=False,
    )
    if export_run.returncode != 0:
        raise RuntimeError(
            f"remote SSH projection failed on {chosen_host} (exit {export_run.returncode}): "
            f"{export_run.stderr.strip()[-400:]}"
        )
    lines = [ln.strip() for ln in export_run.stdout.splitlines() if ln.strip().startswith("{")]
    if not lines:
        raise RuntimeError(f"remote SSH projection on {chosen_host} produced no JSON receipt")
    remote_receipt = json.loads(lines[-1])
    remote_bundle_dir = _validate_remote_bundle_dir(remote_receipt.get("bundle_dir"), chosen_host)

    if local_bundle_dir.exists():
        shutil.rmtree(local_bundle_dir)
    local_bundle_dir.mkdir(parents=True, exist_ok=True)
    fetch_cmd = [
        *ssh_base,
        chosen_host,
        f"tar -cf - -C {shlex.quote(remote_bundle_dir)} .",
    ]
    remote_err_buf = bytearray()
    stderr_thread: threading.Thread | None = None
    remote_rc: int | None = None
    unpack_rc: int | None = None
    remote_tar = subprocess.Popen(fetch_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        assert remote_tar.stdout is not None
        assert remote_tar.stderr is not None
        stderr_thread = threading.Thread(
            target=_drain_stderr_pipe,
            args=(remote_tar.stderr, remote_err_buf),
            daemon=True,
        )
        stderr_thread.start()
        unpack = subprocess.run(
            ["bsdtar", "-xf", "-", "-C", str(local_bundle_dir)],
            stdin=remote_tar.stdout,
            capture_output=True,
            timeout=min(timeout_seconds, 600),
            check=False,
        )
        unpack_rc = unpack.returncode
        remote_tar.stdout.close()
        remote_rc = remote_tar.wait(timeout=15)
    except BaseException:
        shutil.rmtree(local_bundle_dir, ignore_errors=True)
        raise
    finally:
        if remote_tar.stdout is not None and not remote_tar.stdout.closed:
            remote_tar.stdout.close()
        if remote_tar.poll() is None:
            remote_tar.terminate()
            try:
                remote_tar.wait(timeout=5)
            except subprocess.TimeoutExpired:
                remote_tar.kill()
                remote_tar.wait(timeout=5)
        if stderr_thread is not None:
            stderr_thread.join(timeout=5)
        elif remote_tar.stderr is not None and not remote_tar.stderr.closed:
            remote_tar.stderr.close()
    remote_err = remote_err_buf.decode("utf-8", errors="replace").strip()
    if remote_rc != 0 or unpack_rc != 0:
        shutil.rmtree(local_bundle_dir, ignore_errors=True)
        raise RuntimeError(
            f"failed fetching remote projection bundle from {chosen_host}: "
            f"tar={remote_rc} bsdtar={unpack_rc} {remote_err[-300:]}"
        )
    return {
        "transport": "ssh_readonly_fallback",
        "ssh_target": chosen_host,
        "remote_receipt": remote_receipt,
    }


def sync_fleet_node(
    config: VaultConfig,
    node_id: str,
    *,
    fleet_command: str,
    instance: Path | None,
    timeout_seconds: float,
    tokscale_package: str | None = None,
) -> FleetSyncResult:
    snapshot_id = _snapshot_id(node_id)
    import_name = node_id
    script, artifact_path = fleet_projection_request(
        node_id,
        snapshot_id=snapshot_id,
        base_snapshot_id=_base_snapshot_id(config, import_name),
        tokscale_package=tokscale_package,
    )
    local_bundle_dir = fleet_local_bundle_dir(config, node_id, snapshot_id)
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", suffix=".py") as handle:
        handle.write(script)
        handle.flush()
        command = [fleet_command]
        if instance is not None:
            command.extend(["--instance", str(instance)])
        command.extend(
            [
                "data-job",
                "run",
                node_id,
                "--argv-json",
                json.dumps(["python3", "-"]),
                "--stdin-file",
                handle.name,
                "--timeout-seconds",
                str(int(timeout_seconds)),
                "--artifact-path",
                artifact_path,
                "--artifact-destination",
                str(local_bundle_dir),
            ]
        )
        payload = _run_json(command, timeout_seconds=timeout_seconds + 30)
    status = str(payload.get("status") or "unknown")
    if status != "completed" and _should_attempt_ssh_projection_fallback(payload):
        ssh_fallback = _run_ssh_projection_fallback(
            _resolve_fleet_ssh_targets(config, node_id),
            script,
            local_bundle_dir,
            timeout_seconds=timeout_seconds,
        )
        if ssh_fallback is not None:
            payload = {**payload, "status": "completed", "ssh_fallback": ssh_fallback}
            status = "completed"
    if status != "completed":
        return FleetSyncResult(
            node_id=node_id,
            import_name=import_name,
            status=status,
            payload=payload,
            bundle=None,
        )
    bundle = import_machine_projection(
        config,
        node_id,
        local_bundle_dir,
        import_name=import_name,
    )
    if local_bundle_dir.parent.exists():
        for sibling in local_bundle_dir.parent.iterdir():
            if sibling.is_dir() and sibling != local_bundle_dir:
                shutil.rmtree(sibling)
    return FleetSyncResult(
        node_id=node_id,
        import_name=import_name,
        status="synced",
        payload=payload,
        bundle=bundle,
    )


def sync_fleet(
    config: VaultConfig,
    *,
    fleet_command: str,
    instance: Path | None,
    timeout_seconds: float,
    max_workers: int = 8,
    tokscale_package: str | None = None,
) -> FleetSyncSummary:
    nodes = discover_fleet_nodes(
        fleet_command,
        instance=instance,
        timeout_seconds=min(timeout_seconds, 60),
    )
    remote_nodes = [node for node in nodes if not node.local]
    results_by_node: dict[str, FleetSyncResult] = {}
    if remote_nodes:
        with ThreadPoolExecutor(max_workers=min(max_workers, len(remote_nodes))) as executor:
            futures = {
                executor.submit(
                    sync_fleet_node,
                    config,
                    node.node_id,
                    fleet_command=fleet_command,
                    instance=instance,
                    timeout_seconds=timeout_seconds,
                    tokscale_package=tokscale_package,
                ): node.node_id
                for node in remote_nodes
            }
            for future in as_completed(futures):
                node_id = futures[future]
                try:
                    results_by_node[node_id] = future.result()
                except Exception as exc:  # noqa: BLE001 - preserve per-node Fleet fan-out results
                    results_by_node[node_id] = FleetSyncResult(
                        node_id=node_id,
                        import_name=node_id,
                        status="sync_failed",
                        payload={"error": f"{type(exc).__name__}: {exc}"},
                        bundle=None,
                    )
    results = tuple(
        FleetSyncResult(
            node_id=node.node_id,
            import_name=node.node_id,
            status="local_projection" if node.local else results_by_node[node.node_id].status,
            payload={} if node.local else results_by_node[node.node_id].payload,
            bundle=None if node.local else results_by_node[node.node_id].bundle,
        )
        for node in nodes
    )
    return FleetSyncSummary(nodes=tuple(nodes), results=results)
