# mcp-runtime-guard

[![CI](https://github.com/weisssschnee/mcp-runtime-guard/actions/workflows/ci.yml/badge.svg)](https://github.com/weisssschnee/mcp-runtime-guard/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-slate.svg)](LICENSE)

Zero-dependency Python middleware for hardening Model Context Protocol (MCP) and function-calling tool servers against duplicate retries, runaway timeouts, path traversal, and context-window blowups.

## Capabilities

- **Thread-Safe Singleflight Idempotency (`IdempotencyCache`)**: Deduplicates concurrent or sequential retries on mutating tool calls with deep-copy isolation and bounded FIFO/LRU capacity.
- **Workspace Path Jail (`resolve_jailed_path`)**: Canonicalizes relative paths and blocks symlink, dot-dot, null-byte, and root-deletion escapes outside allowed workspace directories.
- **Non-Blocking Wall-Clock Timeouts & Bounded Envelopes (`guarded_invoke`)**: Detaches hung worker threads immediately on timeout (`shutdown(wait=False)`) and bounds oversized tool responses into deterministic model-readable previews.

## Quickstart

```bash
pip install -e ".[dev]"
pytest -q
```

```python
from mcp_runtime_guard import IdempotencyCache, guarded_invoke

cache = IdempotencyCache(max_entries=1024)
env = guarded_invoke(
    "create_ticket",
    {"title": "Latency spike"},
    handler=lambda args: {"id": "T-101", "title": args["title"]},
    timeout_s=2.0,
    idempotency_cache=cache,
    idempotency_key="req-101",
)
assert env.ok and not env.cached_replay
```
