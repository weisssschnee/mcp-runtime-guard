from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import time
import pytest

from mcp_runtime_guard import (
    IdempotencyCache,
    PathBoundaryError,
    guarded_invoke,
    resolve_jailed_path,
)


def test_path_jail_blocks_dotdot_root_and_null_byte(tmp_path: Path) -> None:
    sub = tmp_path / "notes" / "a.txt"
    sub.parent.mkdir(parents=True)
    sub.write_text("ok", encoding="utf-8")
    assert resolve_jailed_path(tmp_path, "notes/a.txt") == sub.resolve()

    for bad in ("../outside.txt", ".", "", "bad\x00path"):
        with pytest.raises(PathBoundaryError):
            resolve_jailed_path(tmp_path, bad)


def test_idempotency_singleflight_concurrency_deepcopy_and_empty_key() -> None:
    calls = {"n": 0}
    cache = IdempotencyCache(max_entries=8)

    def _mutate(args: dict) -> dict:
        time.sleep(0.05)
        calls["n"] += 1
        return {"created_id": f"ID-{calls['n']}", "items": [args["qty"]]}

    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [
            pool.submit(guarded_invoke, "create_order", {"qty": 5}, _mutate, 2.0, 65536, cache, "req-001")
            for _ in range(4)
        ]
        envs = [f.result() for f in futs]

    assert calls["n"] == 1
    assert sum(1 for e in envs if not e.cached_replay) == 1
    assert sum(1 for e in envs if e.cached_replay) == 3

    # Mutating returned data must not corrupt cached copy
    envs[0].data["items"].append(999)
    replay_env = guarded_invoke("create_order", {"qty": 5}, _mutate, idempotency_cache=cache, idempotency_key="req-001")
    assert replay_env.data["items"] == [5]

    env_conflict = guarded_invoke("create_order", {"qty": 99}, _mutate, idempotency_cache=cache, idempotency_key="req-001")
    assert not env_conflict.ok and env_conflict.status == "error"

    env_empty_key = guarded_invoke("create_order", {"qty": 5}, _mutate, idempotency_cache=cache, idempotency_key="")
    assert not env_empty_key.ok and env_empty_key.status == "error"


def test_timeout_isolation_and_payload_bounding() -> None:
    def _slow(_: dict) -> dict:
        time.sleep(0.80)
        return {"done": True}

    t0 = time.perf_counter()
    env = guarded_invoke("slow_probe", {}, _slow, timeout_s=0.06)
    wall_ms = (time.perf_counter() - t0) * 1000.0
    assert not env.ok and env.status == "timeout"
    assert env.elapsed_ms < 250.0 and wall_ms < 250.0

    huge = guarded_invoke("dump_blob", {}, lambda _: {"blob": "A" * 5000}, max_payload_chars=400)
    assert huge.ok and huge.truncated
    assert "truncated_preview" in huge.data
