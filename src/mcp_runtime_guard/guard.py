from __future__ import annotations

from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
import copy
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import threading
import time
from typing import Any, Callable


class PathBoundaryError(PermissionError):
    """Raised when a requested path escapes or targets the workspace root boundary."""


@dataclass(frozen=True)
class GuardEnvelope:
    ok: bool
    status: str
    data: Any
    cached_replay: bool
    elapsed_ms: float
    truncated: bool = False


def resolve_jailed_path(
    workspace_root: Path | str,
    candidate_path: Path | str,
    allow_root: bool = False,
) -> Path:
    """Resolve `candidate_path` and verify it stays strictly inside `workspace_root`."""
    cand_str = str(candidate_path)
    if not cand_str.strip() or "\x00" in cand_str:
        raise PathBoundaryError("Candidate path must be non-empty and free of null bytes.")
    try:
        root = Path(workspace_root).resolve()
        cand = Path(candidate_path)
        resolved = (cand if cand.is_absolute() else (root / cand)).resolve()
    except (OSError, ValueError) as exc:
        raise PathBoundaryError(f"Invalid candidate path '{candidate_path}'.") from exc

    try:
        rel = resolved.relative_to(root)
    except ValueError as exc:
        raise PathBoundaryError(f"Path '{candidate_path}' escapes workspace root.") from exc

    if not allow_root and rel == Path("."):
        raise PathBoundaryError("Candidate path resolves to workspace root itself; pass a child path.")
    return resolved


class _InFlightSlot:
    def __init__(self) -> None:
        self.event = threading.Event()
        self.fingerprint: str = ""
        self.value: Any = None
        self.error: BaseException | None = None


class IdempotencyCache:
    """Thread-safe bounded idempotency ledger with singleflight deduplication and deep-copy isolation."""

    def __init__(self, max_entries: int = 4096) -> None:
        if max_entries < 1:
            raise ValueError("max_entries must be >= 1.")
        self.max_entries = int(max_entries)
        self._lock = threading.Lock()
        self._store: OrderedDict[str, tuple[str, Any]] = OrderedDict()
        self._inflight: dict[str, _InFlightSlot] = {}

    @staticmethod
    def _fingerprint(tool_name: str, arguments: dict[str, Any]) -> str:
        raw = json.dumps(
            {"tool": tool_name, "args": arguments},
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    def get_or_put(
        self,
        idempotency_key: str,
        tool_name: str,
        arguments: dict[str, Any],
        compute_fn: Callable[[], Any],
    ) -> tuple[Any, bool]:
        if not isinstance(idempotency_key, str) or not idempotency_key.strip():
            raise ValueError("idempotency_key must be a non-empty string.")
        fp = self._fingerprint(tool_name, arguments)

        with self._lock:
            if idempotency_key in self._store:
                saved_fp, saved_val = self._store[idempotency_key]
                if saved_fp != fp:
                    raise ValueError(f"Idempotency key '{idempotency_key}' reused with different arguments.")
                self._store.move_to_end(idempotency_key)
                return copy.deepcopy(saved_val), True

            if idempotency_key in self._inflight:
                slot = self._inflight[idempotency_key]
                if slot.fingerprint != fp:
                    raise ValueError(f"Idempotency key '{idempotency_key}' concurrently reused with different arguments.")
                is_leader = False
            else:
                slot = _InFlightSlot()
                slot.fingerprint = fp
                self._inflight[idempotency_key] = slot
                is_leader = True

        if not is_leader:
            slot.event.wait()
            if slot.error is not None:
                raise slot.error
            return copy.deepcopy(slot.value), True

        try:
            val = compute_fn()
            frozen_val = copy.deepcopy(val)
            with self._lock:
                self._store[idempotency_key] = (fp, frozen_val)
                self._store.move_to_end(idempotency_key)
                while len(self._store) > self.max_entries:
                    self._store.popitem(last=False)
                slot.value = frozen_val
                del self._inflight[idempotency_key]
                slot.event.set()
            return copy.deepcopy(frozen_val), False
        except BaseException as exc:
            with self._lock:
                slot.error = exc
                self._inflight.pop(idempotency_key, None)
                slot.event.set()
            raise


def _bound_payload(payload: Any, max_payload_chars: int) -> tuple[Any, bool]:
    try:
        serialized = json.dumps(payload, ensure_ascii=False, default=str)
    except Exception:
        serialized = str(payload)
    if len(serialized) <= max_payload_chars:
        return payload, False
    keep = max(64, max_payload_chars - 96)
    head = keep // 2
    tail = keep - head
    preview = f"{serialized[:head]}\n...[TRUNCATED {len(serialized) - keep} CHARS]...\n{serialized[-tail:]}"
    return {"truncated_preview": preview, "original_chars": len(serialized)}, True


def guarded_invoke(
    tool_name: str,
    arguments: dict[str, Any],
    handler: Callable[[dict[str, Any]], Any],
    timeout_s: float = 10.0,
    max_payload_chars: int = 65_536,
    idempotency_cache: IdempotencyCache | None = None,
    idempotency_key: str | None = None,
) -> GuardEnvelope:
    """Execute `handler(arguments)` under non-blocking wall-clock timeout, payload cap, and idempotency protection."""
    if timeout_s <= 0:
        raise ValueError("timeout_s must be positive.")
    if max_payload_chars < 256:
        raise ValueError("max_payload_chars must be >= 256.")
    t0 = time.perf_counter()

    def _run_once() -> Any:
        pool = ThreadPoolExecutor(max_workers=1)
        try:
            fut = pool.submit(handler, arguments)
            return fut.result(timeout=float(timeout_s))
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

    try:
        if idempotency_cache is not None and idempotency_key is not None:
            result, from_cache = idempotency_cache.get_or_put(idempotency_key, tool_name, arguments, _run_once)
        else:
            result, from_cache = _run_once(), False
        bounded_data, was_trunc = _bound_payload(result, max_payload_chars=max_payload_chars)
        elapsed = (time.perf_counter() - t0) * 1000.0
        return GuardEnvelope(
            ok=True,
            status="ok",
            data=bounded_data,
            cached_replay=from_cache,
            elapsed_ms=elapsed,
            truncated=was_trunc,
        )
    except FuturesTimeoutError:
        elapsed = (time.perf_counter() - t0) * 1000.0
        return GuardEnvelope(
            ok=False,
            status="timeout",
            data={"error": f"Exceeded {timeout_s}s budget"},
            cached_replay=False,
            elapsed_ms=elapsed,
        )
    except Exception as exc:
        elapsed = (time.perf_counter() - t0) * 1000.0
        return GuardEnvelope(ok=False, status="error", data={"error": str(exc)}, cached_replay=False, elapsed_ms=elapsed)
