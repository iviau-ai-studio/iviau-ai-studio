"""Centralized RunPod account credentials and per-Pod authentication tokens.

Security boundary:
- Account-level ``RUNPOD_API_KEY`` is strictly limited to official RunPod
  platform API hosts (``api.runpod.io`` and ``api.runpod.ai``).
- Every Pod provisioned by IVIai Studio receives a dedicated random bearer
  secret (``iviai_pod_<random>``) in ``POD_API_KEY``, persisted locally under
  ``SETTINGS.default_data_dir / "pod_tokens.json"`` (never in ``storage_dir``)
  and auto-discovered across machines via ``GET /v2/pods`` / ``GET /v2/pods/{id}``.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import threading
import time
import urllib.parse
import uuid
from pathlib import Path
from typing import Any

import aiohttp

from forgehub_backend.config import SETTINGS

POD_TOKEN_PREFIX = "iviai_pod_"
_RUNPOD_PLATFORM_HOSTS = frozenset({"api.runpod.io", "api.runpod.ai"})
_POD_PROXY_RE = re.compile(
    r"^https?://([a-zA-Z0-9]+)-\d+\.proxy\.runpod\.net(?:/.*)?$",
    re.IGNORECASE,
)
_NEGATIVE_LOOKUP_TTL_S = 60.0

_LOCK = threading.Lock()
_LOADED_PATH: Path | None = None
_TOKENS: dict[str, str] = {}
_NO_TOKEN_UNTIL: dict[str, float] = {}


def get_runpod_api_key(override: str | None = None) -> str:
    """Return the active RunPod account API key (single centralized lookup point)."""
    if override is not None and override.strip():
        return override.strip()
    return (SETTINGS.runpod_api_key or "").strip()


def is_runpod_platform_url(url: str | None) -> bool:
    """Return True strictly when *url* targets api.runpod.io or api.runpod.ai."""
    raw = (url or "").strip()
    if not raw:
        return False
    parsed = urllib.parse.urlparse(raw)
    if parsed.scheme not in ("http", "https"):
        return False
    host = (parsed.hostname or "").lower()
    return host in _RUNPOD_PLATFORM_HOSTS


def extract_runpod_pod_id(value: str | None) -> str:
    """Extract lowercase Pod ID from a RunPod proxy URL, or '' if not a proxy URL."""
    raw = (value or "").strip()
    m = _POD_PROXY_RE.match(raw)
    return m.group(1).lower() if m else ""


def generate_pod_token() -> str:
    """Generate a high-entropy per-Pod bearer token (256-bit random)."""
    return f"{POD_TOKEN_PREFIX}{secrets.token_urlsafe(32)}"


def _is_secret_placeholder(value: str) -> bool:
    s = (value or "").strip()
    return s.startswith("{{") and s.endswith("}}")


def pod_auth_headers(token: str | None) -> dict[str, str]:
    """Build Authorization header dict for a Pod token, or empty dict if unauthenticated."""
    t = (token or "").strip()
    return {"Authorization": f"Bearer {t}"} if t else {}


def _normalize_store_key(pod_id_or_url: str | None) -> str:
    raw = (pod_id_or_url or "").strip()
    if not raw:
        return ""
    pid = extract_runpod_pod_id(raw)
    if pid:
        return f"pod:{pid}"
    if raw.startswith(("http://", "https://")):
        parsed = urllib.parse.urlparse(raw)
        if parsed.scheme and parsed.netloc:
            return f"url:{parsed.scheme.lower()}://{parsed.netloc.lower()}"
        return f"url:{raw.rstrip('/').lower()}"
    return f"pod:{raw.lower()}"


def _tokens_file() -> Path:
    return SETTINGS.default_data_dir / "pod_tokens.json"


def _ensure_loaded_locked() -> None:
    global _LOADED_PATH, _TOKENS
    path = _tokens_file()
    if _LOADED_PATH == path:
        return
    _LOADED_PATH = path
    _TOKENS = {}
    _NO_TOKEN_UNTIL.clear()
    if not path.is_file():
        return
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            for k, v in raw.items():
                if isinstance(k, str) and isinstance(v, str) and v.strip():
                    _TOKENS[k] = v.strip()
    except Exception:
        _TOKENS = {}


def _save_locked() -> None:
    path = _tokens_file()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex[:8]}.tmp")
        try:
            tmp.write_text(json.dumps(_TOKENS, indent=2, sort_keys=True), encoding="utf-8")
            if os.name != "nt":
                try:
                    os.chmod(tmp, 0o600)
                except OSError:
                    pass
            os.replace(tmp, path)
            if os.name != "nt":
                try:
                    os.chmod(path, 0o600)
                except OSError:
                    pass
        finally:
            tmp.unlink(missing_ok=True)
    except Exception:
        pass


def clear_pod_token_cache() -> None:
    """Reset in-memory Pod token cache (primarily for tests)."""
    global _LOADED_PATH
    with _LOCK:
        _LOADED_PATH = None
        _TOKENS.clear()
        _NO_TOKEN_UNTIL.clear()


def set_pod_token(pod_id_or_url: str, token: str) -> None:
    """Persist a Pod bearer token in the local machine store."""
    key = _normalize_store_key(pod_id_or_url)
    cleaned = (token or "").strip()
    if not key or not cleaned or _is_secret_placeholder(cleaned):
        return
    with _LOCK:
        _ensure_loaded_locked()
        _NO_TOKEN_UNTIL.pop(key, None)
        if _TOKENS.get(key) != cleaned:
            _TOKENS[key] = cleaned
            _save_locked()


def get_cached_pod_token(pod_id_or_url: str) -> str:
    """Return the locally cached Pod bearer token, or '' if absent."""
    key = _normalize_store_key(pod_id_or_url)
    if not key:
        return ""
    with _LOCK:
        _ensure_loaded_locked()
        return _TOKENS.get(key, "")


def delete_pod_token(pod_id_or_url: str) -> bool:
    """Remove a Pod bearer token from the local store (e.g. on Pod termination)."""
    key = _normalize_store_key(pod_id_or_url)
    if not key:
        return False
    with _LOCK:
        _ensure_loaded_locked()
        _NO_TOKEN_UNTIL.pop(key, None)
        existed = key in _TOKENS
        if existed:
            _TOKENS.pop(key, None)
            _save_locked()
        return existed


def ingest_pods_env(pod_items: list[dict[str, Any]]) -> int:
    """Opportunistically cache env.POD_API_KEY values from GET /v2/pods responses.

    Tokens are stored strictly server-side and never returned to the frontend.
    """
    if not isinstance(pod_items, list):
        return 0
    now = time.monotonic()
    updated = 0
    changed = False
    with _LOCK:
        _ensure_loaded_locked()
        for pod in pod_items:
            if not isinstance(pod, dict):
                continue
            pod_id = str(pod.get("id") or "").strip()
            env = pod.get("env")
            if not pod_id or not isinstance(env, dict):
                continue
            key = f"pod:{pod_id.lower()}"
            raw_tok = str(env.get("POD_API_KEY") or "").strip()
            if raw_tok and not _is_secret_placeholder(raw_tok):
                _NO_TOKEN_UNTIL.pop(key, None)
                if _TOKENS.get(key) != raw_tok:
                    _TOKENS[key] = raw_tok
                    changed = True
                updated += 1
            elif "POD_API_KEY" not in env or not raw_tok:
                _NO_TOKEN_UNTIL[key] = now + _NEGATIVE_LOOKUP_TTL_S
                if key in _TOKENS:
                    _TOKENS.pop(key, None)
                    changed = True
        if changed:
            _save_locked()
    return updated


async def fetch_remote_pod_token(
    pod_id: str,
    *,
    api_key: str | None = None,
) -> str:
    """Fetch env.POD_API_KEY for a RunPod Pod via GET https://api.runpod.io/v2/pods/{id}."""
    pid = (pod_id or "").strip()
    if not pid:
        return ""
    acct_key = get_runpod_api_key(api_key)
    if not acct_key:
        return ""
    store_key = f"pod:{pid.lower()}"
    try:
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=12),
            headers={"Authorization": f"Bearer {acct_key}"},
        ) as session:
            async with session.get(f"https://api.runpod.io/v2/pods/{pid}") as resp:
                if not resp.ok:
                    return ""
                data = await resp.json(content_type=None)
    except Exception:
        return ""

    if not isinstance(data, dict):
        return ""
    env = data.get("env")
    if not isinstance(env, dict):
        with _LOCK:
            _ensure_loaded_locked()
            _NO_TOKEN_UNTIL[store_key] = time.monotonic() + _NEGATIVE_LOOKUP_TTL_S
        return ""

    raw_tok = str(env.get("POD_API_KEY") or "").strip()
    if raw_tok and not _is_secret_placeholder(raw_tok):
        set_pod_token(pid, raw_tok)
        return raw_tok

    with _LOCK:
        _ensure_loaded_locked()
        _NO_TOKEN_UNTIL[store_key] = time.monotonic() + _NEGATIVE_LOOKUP_TTL_S
        if store_key in _TOKENS:
            _TOKENS.pop(store_key, None)
            _save_locked()
    return ""


async def resolve_pod_token(
    endpoint_url: str,
    *,
    api_key: str | None = None,
    force_refresh: bool = False,
) -> str:
    """Resolve the bearer token for a Pod or direct URL.

    Never falls back to the RunPod account API key.
    """
    target = (endpoint_url or "").strip()
    if not target or is_runpod_platform_url(target):
        return ""

    pod_id = extract_runpod_pod_id(target)
    if pod_id:
        store_key = f"pod:{pod_id}"
        if not force_refresh:
            cached = get_cached_pod_token(pod_id)
            if cached:
                return cached
            with _LOCK:
                if _NO_TOKEN_UNTIL.get(store_key, 0.0) > time.monotonic():
                    return ""
        return await fetch_remote_pod_token(pod_id, api_key=api_key)

    # Non-RunPod direct URL (e.g. localhost / self-hosted): local store only, never account key.
    return get_cached_pod_token(target)
