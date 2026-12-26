"""Unit tests for per-Pod authentication isolation and RunPod credential boundaries."""

import asyncio
import json

import aiohttp
import pytest
from aiohttp import web

from forgehub_backend import runpod_auth, runpod_client
from forgehub_backend.config import SETTINGS
from forgehub_backend.executor import RunPodServerlessBackend
from forgehub_backend.runpod_auth import (
    POD_TOKEN_PREFIX,
    clear_pod_token_cache,
    delete_pod_token,
    get_cached_pod_token,
    ingest_pods_env,
    is_runpod_platform_url,
    resolve_pod_token,
    set_pod_token,
)
from forgehub_backend.runpod_client import RunPodClient


@pytest.fixture(autouse=True)
def isolated_pod_auth(tmp_path, monkeypatch):
    monkeypatch.setattr(SETTINGS, "default_data_dir", tmp_path / "app_data")
    monkeypatch.setattr(SETTINGS, "storage_dir", tmp_path / "shared_storage")
    monkeypatch.setattr(SETTINGS, "runpod_api_key", "rpa_master_account_secret")
    clear_pod_token_cache()
    yield
    clear_pod_token_cache()


def test_is_runpod_platform_url_strict_host_boundary():
    assert is_runpod_platform_url("https://api.runpod.io/v2/pods") is True
    assert is_runpod_platform_url("https://api.runpod.ai/v2/ep123/run") is True
    assert is_runpod_platform_url("https://abc123-8000.proxy.runpod.net") is False
    assert is_runpod_platform_url("http://localhost:8000") is False
    assert is_runpod_platform_url("https://evil.example/api.runpod.ai/v2/x") is False
    assert is_runpod_platform_url("https://api.runpod.ai.evil.example/v2/x") is False
    assert is_runpod_platform_url("") is False


def test_pod_create_generates_random_token_and_never_propagates_account_key():
    spec = {
        "name": "gpu-test",
        "imageName": "marcoscmonteiro/iviai-server:latest",
        "gpuTypeIds": ["NVIDIA RTX A6000"],
        "gpuCount": 1,
    }
    norm1 = runpod_client._normalize_pod_create_spec(spec, api_key="rpa_master_account_secret")
    norm2 = runpod_client._normalize_pod_create_spec(spec, api_key="rpa_master_account_secret")

    tok1 = norm1["env"]["POD_API_KEY"]
    tok2 = norm2["env"]["POD_API_KEY"]
    assert tok1.startswith(POD_TOKEN_PREFIX)
    assert tok2.startswith(POD_TOKEN_PREFIX)
    assert tok1 != tok2
    assert tok1 != "rpa_master_account_secret"
    assert "RUNPOD_API_KEY" not in norm1["env"]
    assert "rpa_master_account_secret" not in json.dumps(norm1)

    # Explicit custom POD_API_KEY is preserved
    custom = runpod_client._normalize_pod_create_spec(
        {**spec, "env": {"POD_API_KEY": "my_custom_pod_secret"}},
        api_key="rpa_master_account_secret",
    )
    assert custom["env"]["POD_API_KEY"] == "my_custom_pod_secret"


def test_pod_tokens_persisted_in_default_data_dir_not_storage_dir(tmp_path):
    set_pod_token("podXYZ", "iviai_pod_token_abc")
    expected_file = SETTINGS.default_data_dir / "pod_tokens.json"
    assert expected_file.is_file()
    assert not (SETTINGS.storage_dir / "pod_tokens.json").exists()

    # Reload from disk
    clear_pod_token_cache()
    assert get_cached_pod_token("https://podxyz-8000.proxy.runpod.net") == "iviai_pod_token_abc"

    assert delete_pod_token("podXYZ") is True
    clear_pod_token_cache()
    assert get_cached_pod_token("podXYZ") == ""


def test_ingest_pods_env_caches_tokens_and_ignores_secret_placeholders():
    raw_pods = [
        {"id": "podA", "env": {"POD_API_KEY": "iviai_pod_from_list_A"}},
        {"id": "podB", "env": {"POD_API_KEY": "{{ RUNPOD_SECRET_my_pod }}"}},
        {"id": "podC", "env": {"OTHER": "1"}},
    ]
    count = ingest_pods_env(raw_pods)
    assert count == 1
    assert get_cached_pod_token("podA") == "iviai_pod_from_list_A"
    assert get_cached_pod_token("podB") == ""
    assert get_cached_pod_token("podC") == ""


@pytest.mark.asyncio
async def test_create_pod_stores_token_and_terminate_pod_deletes_it(monkeypatch):
    posted_payloads = []

    class _FakeResp:
        def __init__(self, status, data):
            self.status = status
            self.ok = 200 <= status < 300
            self._data = data

        async def text(self):
            return json.dumps(self._data)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class _FakeSession:
        def __init__(self, *args, **kwargs):
            self.headers = kwargs.get("headers") or {}

        def post(self, url, json=None):
            posted_payloads.append((url, self.headers, json))
            if url == "https://api.runpod.io/v2/pods":
                return _FakeResp(200, {"id": "podNew123"})
            return _FakeResp(200, {"id": "podNew123", "status": "TERMINATED"})

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    monkeypatch.setattr(aiohttp, "ClientSession", _FakeSession)

    created = await runpod_client.create_pod({
        "name": "gpu-new",
        "imageName": "marcoscmonteiro/iviai-server:latest",
        "gpuTypeIds": ["NVIDIA RTX A6000"],
    })
    assert created["id"] == "podNew123"
    create_url, create_hdrs, create_body = posted_payloads[0]
    assert create_url == "https://api.runpod.io/v2/pods"
    assert create_hdrs["Authorization"] == "Bearer rpa_master_account_secret"
    pod_tok = create_body["env"]["POD_API_KEY"]
    assert pod_tok.startswith(POD_TOKEN_PREFIX)
    assert pod_tok != "rpa_master_account_secret"
    assert get_cached_pod_token("podNew123") == pod_tok

    await runpod_client.terminate_pod("https://podNew123-8000.proxy.runpod.net")
    assert get_cached_pod_token("podNew123") == ""


@pytest.mark.asyncio
async def test_runpod_client_pod_uses_pod_token_autodiscovery_and_401_retry(monkeypatch):
    seen_pod_auth = []
    remote_lookups = []
    current_pod_secret = {"val": "iviai_pod_remote_v1"}

    async def handle_status(request: web.Request) -> web.Response:
        auth = request.headers.get("Authorization", "")
        seen_pod_auth.append(auth)
        assert "rpa_master_account_secret" not in auth
        if auth != f"Bearer {current_pod_secret['val']}":
            return web.json_response({"error": "Unauthorized"}, status=401)
        return web.json_response({"id": "j1", "status": "COMPLETED"})

    app = web.Application()
    app.router.add_get("/status/{job_id}", handle_status)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    async def fake_fetch_remote(pod_id, *, api_key=None):
        remote_lookups.append((pod_id, api_key))
        tok = current_pod_secret["val"]
        set_pod_token(pod_id, tok)
        return tok

    # Pretend our local test server URL is a RunPod proxy URL for pod "podmulti1"
    monkeypatch.setattr(runpod_auth, "extract_runpod_pod_id", lambda u: "podmulti1" if f":{port}" in (u or "") else "")
    monkeypatch.setattr(runpod_client, "extract_runpod_pod_id", lambda u: "podmulti1" if f":{port}" in (u or "") else "")
    monkeypatch.setattr(runpod_auth, "fetch_remote_pod_token", fake_fetch_remote)

    try:
        client = RunPodClient(base_url=f"http://127.0.0.1:{port}")
        # 1) Cache miss -> auto-discovers via api.runpod.io and succeeds
        res = await client.status("j1")
        assert res["status"] == "COMPLETED"
        assert len(remote_lookups) == 1
        assert remote_lookups[0] == ("podmulti1", "rpa_master_account_secret")
        assert seen_pod_auth[-1] == "Bearer iviai_pod_remote_v1"

        # 2) Cache hit -> no extra remote lookup
        res2 = await client.status("j1")
        assert res2["status"] == "COMPLETED"
        assert len(remote_lookups) == 1

        # 3) Rotate secret on Pod -> 401 triggers single force_refresh retry and succeeds
        current_pod_secret["val"] = "iviai_pod_remote_v2"
        res3 = await client.status("j1")
        assert res3["status"] == "COMPLETED"
        assert len(remote_lookups) == 2
        assert seen_pod_auth[-2] == "Bearer iviai_pod_remote_v1"
        assert seen_pod_auth[-1] == "Bearer iviai_pod_remote_v2"
        await client.close()
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_non_runpod_url_never_receives_account_api_key(monkeypatch):
    seen_headers = []

    async def handle_health(request: web.Request) -> web.Response:
        seen_headers.append(dict(request.headers))
        return web.json_response({"status": "ok"})

    app = web.Application()
    app.router.add_get("/health", handle_health)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    async def fail_remote(*args, **kwargs):
        raise AssertionError("Non-RunPod URL must never query api.runpod.io")

    monkeypatch.setattr(runpod_auth, "fetch_remote_pod_token", fail_remote)

    try:
        base = f"http://127.0.0.1:{port}"
        client = RunPodClient(base_url=base)
        res = await client.health()
        assert res["status"] == "ok"
        assert "Authorization" not in seen_headers[-1]

        # If a local URL token is stored, it is used instead of RUNPOD_API_KEY
        set_pod_token(base, "selfhosted_secret_99")
        res2 = await client.health()
        assert res2["status"] == "ok"
        assert seen_headers[-1]["Authorization"] == "Bearer selfhosted_secret_99"
        await client.close()
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_serverless_client_still_sends_runpod_account_key():
    client = RunPodClient(endpoint_id="ep_sv_123")
    hdrs = await client._auth_headers()
    assert hdrs == {"Authorization": "Bearer rpa_master_account_secret"}


@pytest.mark.asyncio
async def test_pod_helper_endpoints_and_sse_never_send_account_key(monkeypatch):
    seen_auth = {}

    async def _check(name: str, request: web.Request, payload: dict):
        auth = request.headers.get("Authorization", "")
        seen_auth[name] = auth
        assert "rpa_master_account_secret" not in auth
        if auth != "Bearer iviai_pod_helper_tok":
            return web.json_response({"error": "Unauthorized"}, status=401)
        return web.json_response(payload)

    async def handle_free(req):
        return await _check("free", req, {"freed": True})

    async def handle_logs(req):
        return await _check("logs", req, {"lines": ["ok"]})

    async def handle_maint_start(req):
        return await _check("maint_start", req, {"started": True})

    async def handle_maint_status(req):
        return await _check("maint_status", req, {"status": "idle"})

    async def handle_events(req):
        auth = req.headers.get("Authorization", "")
        seen_auth["events"] = auth
        assert "rpa_master_account_secret" not in auth
        if auth != "Bearer iviai_pod_helper_tok":
            return web.json_response({"error": "Unauthorized"}, status=401)
        resp = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream"})
        await resp.prepare(req)
        await resp.write(b'event: done\ndata: {"id":"j9","status":"COMPLETED"}\n\n')
        await resp.write_eof()
        return resp

    app = web.Application()
    app.router.add_post("/free", handle_free)
    app.router.add_get("/logs", handle_logs)
    app.router.add_post("/maintenance/update-models", handle_maint_start)
    app.router.add_get("/maintenance/status", handle_maint_status)
    app.router.add_get("/events/{job_id}", handle_events)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base = f"http://127.0.0.1:{port}"
    set_pod_token(base, "iviai_pod_helper_tok")

    try:
        assert (await runpod_client.free_pod_vram(base))["freed"] is True
        assert (await runpod_client.get_pod_logs(base))["lines"] == ["ok"]
        assert (await runpod_client.trigger_pod_model_update(base, {"dry_run": True}))["started"] is True
        assert (await runpod_client.get_pod_maintenance_status(base))["status"] == "idle"

        backend = RunPodServerlessBackend(auto_monitor=False)
        await backend._listen_pod_sse("j9", base)
        assert backend._sse_terminal_payloads["j9"]["status"] == "COMPLETED"

        for k in ("free", "logs", "maint_start", "maint_status", "events"):
            assert seen_auth[k] == "Bearer iviai_pod_helper_tok"
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_negative_lookup_cache_prevents_repeated_remote_calls(monkeypatch):
    calls = []

    async def fake_fetch(pod_id, *, api_key=None):
        calls.append(pod_id)
        with runpod_auth._LOCK:
            runpod_auth._NO_TOKEN_UNTIL[f"pod:{pod_id.lower()}"] = 10**12
        return ""

    monkeypatch.setattr(runpod_auth, "fetch_remote_pod_token", fake_fetch)

    url = "https://openpod99-8000.proxy.runpod.net"
    assert await resolve_pod_token(url) == ""
    assert await resolve_pod_token(url) == ""
    assert calls == ["openpod99"]

    # force_refresh bypasses negative cache
    assert await resolve_pod_token(url, force_refresh=True) == ""
    assert calls == ["openpod99", "openpod99"]
