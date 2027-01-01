from __future__ import annotations

from collections import defaultdict
from dataclasses import replace
from datetime import UTC, datetime
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import tempfile
from typing import Callable
import uuid

from .archive import sha256_file
from .archive_backend import _member_from_record
from .archive_catalog import query_catalog
from .archive_model import ArchiveFileRecord, CatalogEntry, RestorePlan, payload_sha256, validate_relative_path
from .archive_ops import archive_backend
from .archive_sources import (
    _antigravity_session_id,
    _is_openclaw_sqlite,
    _resolve_source_path,
    _verify_sqlite_file,
    load_or_create_machine_id,
)
from .config import VaultConfig


IN_PLACE_ALLOWED_CLIENTS = frozenset({"codex", "antigravity", "claude"})


def _plan_id() -> str:
    return f"plan-{datetime.now(UTC).strftime('%Y%m%dT%H%M%S%fZ')}-{uuid.uuid4().hex[:8]}"


def build_restore_plan(
    config: VaultConfig,
    *,
    destination: Path,
    from_at: str | None = None,
    to_at: str | None = None,
    machine_id: str | None = None,
    client: str | None = "codex",
    session_id: str | None = None,
    source_id: str | None = None,
    collision_policy: str = "error",
) -> RestorePlan:
    """Plan a staging restore for one client or all catalog clients."""
    if collision_policy not in {"error", "overwrite"}:
        raise ValueError(f"unsupported collision policy: {collision_policy}")
    entries = tuple(
        query_catalog(
            config,
            from_at=from_at,
            to_at=to_at,
            machine_id=machine_id,
            client=client,
            session_id=session_id,
            source_id=source_id,
        )
    )
    plan = RestorePlan(
        plan_id=_plan_id(),
        created_at=datetime.now(UTC).isoformat(),
        mode="staging",
        as_of_snapshot_id=None,
        from_at=from_at,
        to_at=to_at,
        destination=str(destination.expanduser()),
        collision_policy=collision_policy,
        entries=entries,
        plan_digest="",
    )
    plan_digest = payload_sha256({key: value for key, value in plan.to_payload().items() if key != "plan_digest"})
    return replace(plan, plan_digest=plan_digest)


def write_restore_plan(plan: RestorePlan, path: Path) -> Path:
    path = path.expanduser()
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(json.dumps(plan.to_payload(), indent=2, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)
    return path


def load_restore_plan(path: Path) -> RestorePlan:
    payload = json.loads(path.expanduser().read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or payload.get("schema_version") != "archive.restore-plan.v1":
        raise ValueError(f"invalid restore plan: {path}")
    entries = tuple(_entry_from_payload(item) for item in payload.get("entries", []) if isinstance(item, dict))
    plan = RestorePlan(
        plan_id=str(payload["plan_id"]),
        created_at=str(payload["created_at"]),
        mode=str(payload["mode"]),
        as_of_snapshot_id=payload.get("as_of_snapshot_id") if isinstance(payload.get("as_of_snapshot_id"), str) else None,
        from_at=payload.get("from_at") if isinstance(payload.get("from_at"), str) else None,
        to_at=payload.get("to_at") if isinstance(payload.get("to_at"), str) else None,
        destination=str(payload["destination"]),
        collision_policy=str(payload["collision_policy"]),
        entries=entries,
        plan_digest=str(payload["plan_digest"]),
    )
    if plan.mode != "staging":
        raise ValueError("restore plan mode must be staging")
    expected = payload_sha256({key: value for key, value in plan.to_payload().items() if key != "plan_digest"})
    if expected != plan.plan_digest:
        raise ValueError(f"restore plan digest mismatch: {path}")
    return plan


def _ensure_no_symlinks(path: Path) -> None:
    for candidate in (path, *path.parents):
        if candidate.is_symlink():
            raise ValueError(f"symlink path is excluded: {candidate}")


def _copy_overwrite(extracted: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f".{target.name}.{os.getpid()}.restore")
    try:
        shutil.copy2(extracted, temporary)
        temporary.replace(target)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def _link_nonclobber(extracted: Path, target: Path) -> None:
    _ensure_no_symlinks(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f".{target.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.restore")
    try:
        shutil.copy2(extracted, temporary)
        os.link(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)


def _extract_and_verify_batches(
    backend,
    grouped: dict[str, list[tuple[CatalogEntry, ArchiveFileRecord, str, Path]]],
    *,
    prefix: str,
    place_fn: Callable[[Path, Path], None],
    verify_openclaw_sqlite: bool,
) -> tuple[list[dict[str, object]], int]:
    restored: list[dict[str, object]] = []
    sqlite_verified = 0
    with tempfile.TemporaryDirectory(prefix=prefix) as staging_dir:
        staging_root = Path(staging_dir)
        for index, (restic_id, items) in enumerate(sorted(grouped.items())):
            batch_root = staging_root / f"batch-{index}"
            members = tuple(sorted({member for _, _, member, _ in items}))
            backend.restore_entries(restic_id, members, batch_root)
            for entry, _, member, target in items:
                extracted = batch_root / Path(member)
                if not extracted.is_file() or extracted.is_symlink():
                    raise ValueError(f"restored restic member is missing or not a regular file: {member}")
                actual = (extracted.stat().st_size, sha256_file(extracted))
                if actual != (entry.bytes, entry.sha256):
                    raise ValueError(f"restored member checksum mismatch: {entry.path}")
                if (
                    verify_openclaw_sqlite
                    and entry.client == "openclaw"
                    and (entry.parse_status == "sqlite" or _is_openclaw_sqlite(extracted))
                    and entry.bytes > 0
                ):
                    _verify_sqlite_file(extracted)
                    sqlite_verified += 1
                place_fn(extracted, target)
                restored.append({"path": entry.path, "destination": str(target), "sha256": entry.sha256})
    return restored, sqlite_verified


def restore_plan(config: VaultConfig, plan: RestorePlan) -> dict[str, object]:
    backend = archive_backend(config)
    with backend.shared_operation_lock("archive-restore"):
        destination = Path(plan.destination).expanduser()
        snapshots = {path.name: backend.load_verified_metadata(path) for path in backend.iter_snapshot_dirs()}

        grouped: dict[str, list[tuple[CatalogEntry, ArchiveFileRecord, str, Path]]] = defaultdict(list)
        targets: set[Path] = set()
        for entry in plan.entries:
            published = snapshots.get(entry.snapshot_id)
            if published is None:
                raise ValueError(f"snapshot referenced by restore plan is missing: {entry.snapshot_id}")
            restic_id = published.snapshot.restic_snapshot_id
            if not restic_id:
                raise ValueError(f"snapshot has no restic snapshot binding: {entry.snapshot_id}")
            matched = next(
                (
                    (manifest, record)
                    for manifest in published.manifests
                    for record in manifest.files
                    if manifest.source.source_id == entry.source_id and record.path == entry.path
                ),
                None,
            )
            if matched is None:
                raise ValueError(f"restore entry is missing from snapshot manifest: {entry.path}")
            manifest, record = matched
            member = validate_relative_path(record.member or _member_from_record(manifest.source, record))
            relative = Path(validate_relative_path(entry.path))
            target = destination / relative
            if plan.collision_policy == "error" and (target in targets or target.exists()):
                raise FileExistsError(target)
            targets.add(target)
            grouped[restic_id].append((entry, record, member, target))

        destination.mkdir(parents=True, exist_ok=True)
        restored, sqlite_verified = _extract_and_verify_batches(
            backend,
            grouped,
            prefix="asv-restic-restore-",
            place_fn=_copy_overwrite,
            verify_openclaw_sqlite=True,
        )

    return {
        "status": "verified",
        "plan_id": plan.plan_id,
        "destination": str(destination),
        "restored_files": len(restored),
        "sqlite_verified_files": sqlite_verified,
        "restored": restored,
    }


def _match_snapshot_member(published, entry: CatalogEntry):
    matched = next(
        (
            (manifest, record)
            for manifest in published.manifests
            for record in manifest.files
            if manifest.source.source_id == entry.source_id and record.path == entry.path
        ),
        None,
    )
    if matched is None:
        raise ValueError(f"restore entry is missing from snapshot manifest: {entry.path}")
    return matched


def pull_archive(
    config: VaultConfig,
    *,
    destination: Path | None = None,
    in_place: bool = False,
    from_at: str | None = None,
    to_at: str | None = None,
    machine_id: str | None = None,
    client: str | None = "codex",
    session_id: str | None = None,
    source_id: str | None = None,
    collision_policy: str = "error",
    dry_run: bool = False,
) -> dict[str, object]:
    """Restore archived entries in one step to a staging dir or safely in-place."""
    if bool(destination is not None) == bool(in_place):
        raise ValueError("specify exactly one of destination or in_place")

    if not in_place:
        assert destination is not None
        plan = build_restore_plan(
            config,
            destination=destination,
            from_at=from_at,
            to_at=to_at,
            machine_id=machine_id,
            client=client,
            session_id=session_id,
            source_id=source_id,
            collision_policy=collision_policy,
        )
        if not plan.entries:
            return {
                "status": "no_matches",
                "mode": "staging",
                "destination": plan.destination,
                "restored_files": 0,
                "sqlite_verified_files": 0,
                "restored": [],
            }
        if dry_run:
            dest_root = Path(plan.destination)
            return {
                "status": "planned",
                "mode": "staging",
                "dry_run": True,
                "plan_id": plan.plan_id,
                "destination": plan.destination,
                "file_count": len(plan.entries),
                "total_bytes": sum(entry.bytes for entry in plan.entries),
                "entries": [
                    {
                        "path": entry.path,
                        "destination": str(dest_root / Path(validate_relative_path(entry.path))),
                        "client": entry.client,
                        "session_id": entry.session_id,
                        "bytes": entry.bytes,
                        "sha256": entry.sha256,
                    }
                    for entry in plan.entries
                ],
            }
        return {**restore_plan(config, plan), "mode": "staging"}

    if collision_policy != "error":
        raise ValueError("in-place restore only supports collision_policy='error'")
    if not session_id:
        raise ValueError("in-place restore requires --session-id; use --destination for bulk staging restore")
    if client not in IN_PLACE_ALLOWED_CLIENTS:
        raise ValueError(
            f"in-place restore is only supported for codex, antigravity, or claude (got {client!r}); use --destination for staging restore"
        )
    local_machine_id = load_or_create_machine_id(config)
    if machine_id is not None and machine_id != local_machine_id:
        raise ValueError(
            "in-place restore only supports snapshots from the current machine; use --destination for cross-machine restore"
        )

    entries = query_catalog(
        config,
        from_at=from_at,
        to_at=to_at,
        machine_id=local_machine_id,
        client=client,
        session_id=session_id,
        source_id=source_id,
    )
    if not entries:
        return {
            "status": "no_matches",
            "mode": "in_place",
            "client": client,
            "session_id": session_id,
            "restored_files": 0,
            "sqlite_verified_files": 0,
            "restored": [],
        }

    backend = archive_backend(config)
    with backend.shared_operation_lock("archive-pull"):
        snapshot_dirs = {path.name: path for path in backend.iter_snapshot_dirs(machine_id=local_machine_id)}
        snapshots = {}
        for sid in sorted({entry.snapshot_id for entry in entries}):
            snapshot_dir = snapshot_dirs.get(sid)
            if snapshot_dir is None:
                raise ValueError(f"snapshot referenced by restore plan is missing: {sid}")
            snapshots[sid] = backend.load_verified_metadata(snapshot_dir)

        configured_roots = {_resolve_source_path(config, item.path): item for item in config.archive.source_paths}
        grouped: dict[str, list[tuple[CatalogEntry, ArchiveFileRecord, str, Path]]] = defaultdict(list)
        planned_items: list[tuple[CatalogEntry, ArchiveFileRecord, str, Path]] = []
        targets: set[Path] = set()
        skipped_non_archived = 0

        for entry in entries:
            published = snapshots[entry.snapshot_id]
            restic_id = published.snapshot.restic_snapshot_id
            if not restic_id:
                raise ValueError(f"snapshot has no restic snapshot binding: {entry.snapshot_id}")
            manifest, record = _match_snapshot_member(published, entry)
            if manifest.source.machine_id != local_machine_id or manifest.source.client != client:
                raise ValueError(f"snapshot source identity mismatch for in-place restore: {entry.path}")
            root = Path(manifest.source.root_path)
            if root not in configured_roots or not root.is_dir():
                raise ValueError(f"in-place target root is not configured on this host: {root}")
            _ensure_no_symlinks(root)
            member = validate_relative_path(record.member or _member_from_record(manifest.source, record))
            if client == "codex" and PurePosixPath(member).parts[:1] != ("archived_sessions",):
                skipped_non_archived += 1
                continue
            target = root / Path(member)
            if not target.is_relative_to(root):
                raise ValueError(f"in-place target escapes configured root: {target}")
            if client == "antigravity" and _antigravity_session_id(root, target) != session_id:
                raise ValueError(f"Antigravity archive member does not match session {session_id}: {member}")
            if client == "claude" and not member.endswith(".jsonl"):
                raise ValueError(f"Claude archive member is not a JSONL transcript: {member}")
            _ensure_no_symlinks(target)
            if target in targets or target.exists() or target.is_symlink():
                raise FileExistsError(target)
            targets.add(target)
            item = (entry, record, member, target)
            grouped[restic_id].append(item)
            planned_items.append(item)

        if not planned_items:
            if client == "codex" and skipped_non_archived > 0:
                raise ValueError(
                    f"no archived_sessions member found for Codex session {session_id}; in-place restore only recalls archived_sessions (use --destination for staging restore)"
                )
            return {
                "status": "no_matches",
                "mode": "in_place",
                "client": client,
                "session_id": session_id,
                "restored_files": 0,
                "sqlite_verified_files": 0,
                "restored": [],
            }

        if dry_run:
            return {
                "status": "planned",
                "mode": "in_place",
                "dry_run": True,
                "client": client,
                "session_id": session_id,
                "file_count": len(planned_items),
                "total_bytes": sum(entry.bytes for entry, _, _, _ in planned_items),
                "skipped_non_archived_files": skipped_non_archived,
                "entries": [
                    {
                        "path": entry.path,
                        "destination": str(target),
                        "client": entry.client,
                        "session_id": entry.session_id,
                        "bytes": entry.bytes,
                        "sha256": entry.sha256,
                    }
                    for entry, _, _, target in planned_items
                ],
            }

        restored, _ = _extract_and_verify_batches(
            backend,
            grouped,
            prefix="asv-restic-pull-",
            place_fn=_link_nonclobber,
            verify_openclaw_sqlite=False,
        )
    return {
        "status": "verified",
        "mode": "in_place",
        "client": client,
        "session_id": session_id,
        "restored_files": len(restored),
        "sqlite_verified_files": 0,
        "skipped_non_archived_files": skipped_non_archived,
        "restored": restored,
    }


def _entry_from_payload(payload: object) -> CatalogEntry:
    if not isinstance(payload, dict):
        raise ValueError("restore plan entry is invalid")
    return CatalogEntry(
        machine_id=str(payload["machine_id"]),
        source_id=str(payload["source_id"]),
        client=str(payload["client"]),
        session_id=str(payload["session_id"]),
        snapshot_id=str(payload["snapshot_id"]),
        path=str(payload["path"]),
        start_at=payload.get("start_at") if isinstance(payload.get("start_at"), str) else None,
        end_at=payload.get("end_at") if isinstance(payload.get("end_at"), str) else None,
        bytes=int(payload["bytes"]),
        sha256=str(payload["sha256"]),
        parse_status=str(payload.get("parse_status", "opaque")),
    )
