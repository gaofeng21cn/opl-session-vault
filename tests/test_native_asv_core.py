from __future__ import annotations

import gzip
import json
from pathlib import Path
import shutil
import subprocess

import pytest

from agent_session_vault import cold_archive, projection
from agent_session_vault.native_accel import (
    find_asv_core_bin,
    native_collect_cold,
    native_project_batch,
)


def _sample_codex_lines() -> list[str]:
    return [
        json.dumps(
            {
                "timestamp": "2026-12-20T01:00:00Z",
                "type": "session_meta",
                "secret": "must_be_dropped",
                "payload": {
                    "id": "sess-1",
                    "cwd": "/tmp/work",
                    "model_provider": "openai",
                    "private_env": "drop_me",
                },
            }
        ),
        json.dumps(
            {
                "timestamp": "2026-12-20T01:00:01Z",
                "type": "event_msg",
                "payload": {
                    "type": "user_message",
                    "message": "   <environment_context>\nsecret prompt",
                    "raw_blob": "drop",
                },
            }
        ),
        json.dumps(
            {
                "timestamp": "2026-12-20T01:00:02Z",
                "type": "event_msg",
                "payload": {"type": "token_count", "info": {"tokens": 42}},
            }
        ),
        json.dumps(
            {
                "timestamp": "2026-12-20T01:00:03Z",
                "type": "token_usage_record",
                "payload": {
                    "response_id": "r-1",
                    "thread_id": "th-1",
                    "service_tier": "default",
                    "usage": {
                        "input_tokens": 120,
                        "output_tokens": 45,
                        "cached_input_tokens": 80,
                        "total_tokens": 165,
                        "unlisted": 999,
                    },
                },
            }
        ),
    ]


def test_native_asv_core_binary_discovered() -> None:
    binary = find_asv_core_bin()
    assert binary is not None, "asv-core release binary must be built before running native tests"


def test_native_vs_python_codex_projection_byte_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_text = "\n".join(_sample_codex_lines()) + "\n"
    plain_src = tmp_path / "plain.jsonl"
    plain_src.write_text(raw_text, encoding="utf-8")

    gz_src = tmp_path / "compressed.jsonl.gz"
    with gzip.open(gz_src, "wt", encoding="utf-8") as fh:
        fh.write(raw_text)

    sources = [plain_src, gz_src]
    if shutil.which("zstd"):
        zst_src = tmp_path / "compressed.jsonl.zst"
        subprocess.run(
            ["zstd", "-q", "-o", str(zst_src), str(plain_src)],
            check=True,
        )
        sources.append(zst_src)

    for src in sources:
        out_native = tmp_path / f"native_{src.name}.out.jsonl"
        out_py = tmp_path / f"py_{src.name}.out.jsonl"

        monkeypatch.delenv("ASV_DISABLE_NATIVE", raising=False)
        res_native = projection.build_codex_projection_file(src, out_native)

        monkeypatch.setenv("ASV_DISABLE_NATIVE", "1")
        res_py = projection.build_codex_projection_file(src, out_py)

        assert res_native == res_py
        assert out_native.read_bytes() == out_py.read_bytes()


def test_native_batch_projection_and_cold_collect_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_text = "\n".join(_sample_codex_lines()) + "\n"
    batch_items: list[dict[str, str]] = []
    for idx in range(6):
        src = tmp_path / "src" / f"rollout-{idx}.jsonl"
        src.parent.mkdir(parents=True, exist_ok=True)
        src.write_text(raw_text, encoding="utf-8")
        dst = tmp_path / "dst" / f"rollout-{idx}.jsonl"
        batch_items.append({"client": "codex", "source": str(src), "dest": str(dst)})

    res_map = native_project_batch(batch_items)
    assert res_map is not None
    assert len(res_map) == 6
    for entry in batch_items:
        assert Path(entry["dest"]).is_file()
        assert res_map[entry["dest"]]["token_events"] == 1

    # Verify cold_archive.collect parity (including SHA-256 hashes and lockfile rejection)
    codex_root = tmp_path / "codex_home"
    unit_dir = codex_root / "recovery" / "batch-20250101"
    (unit_dir / "nested").mkdir(parents=True)
    (unit_dir / "a.txt").write_bytes(b"alpha" * 200)
    (unit_dir / "nested" / "Cargo.lock").write_bytes(b"# allowed dependency lock\n")

    native_tree = native_collect_cold(codex_root, unit_dir, hashes=True)
    assert native_tree is not None

    monkeypatch.setenv("ASV_DISABLE_NATIVE", "1")
    py_tree = cold_archive.collect(codex_root, unit_dir, hashes=True)

    assert native_tree["files"] == py_tree["files"]
    assert native_tree["directories"] == py_tree["directories"]
    assert native_tree["file_count"] == py_tree["file_count"]
    assert native_tree["logical_bytes"] == py_tree["logical_bytes"]

    # Adversarial check: active .lease file must raise ValueError in native path too
    monkeypatch.delenv("ASV_DISABLE_NATIVE", raising=False)
    (unit_dir / "active.lease").write_text("held", encoding="utf-8")
    with pytest.raises(ValueError, match="worktree or lock/lease material is retained"):
        cold_archive.collect(codex_root, unit_dir, hashes=False)
