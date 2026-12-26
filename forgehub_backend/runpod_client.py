"""Async client for the RunPod serverless HTTP API (/run + /status)."""

import asyncio
import datetime as dt
import json
import re
import time
import urllib.parse
from typing import Any

import aiohttp

from forgehub_backend.config import SETTINGS, is_direct_url, runpod_base_url_for
from forgehub_backend.runpod_auth import (
    delete_pod_token,
    extract_runpod_pod_id,
    generate_pod_token,
    get_runpod_api_key,
    ingest_pods_env,
    is_runpod_platform_url,
    pod_auth_headers,
    resolve_pod_token,
    set_pod_token,
)


TERMINAL_STATES = {"COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"}
_UNSET = object()
_VALID_SCALER_TYPES = {"QUEUE_DELAY", "REQUEST_COUNT"}
_VALID_POD_ACTIONS = {"start", "stop", "restart"}
RUNPOD_S3_DATACENTERS = frozenset({
    "eu-cz-1", "eu-ro-1", "eur-is-1", "eur-no-1",
    "us-ca-2", "us-ga-2", "us-il-1", "us-ks-2", "us-md-1",
    "us-mo-1", "us-mo-2", "us-nc-1", "us-nc-2", "us-ne-1", "us-wa-1",
})


def is_runpod_s3_datacenter(dc: str | None) -> bool:
    return bool(dc and dc.strip().lower() in RUNPOD_S3_DATACENTERS)


def runpod_s3_endpoint_for(dc: str | None) -> str:
    cleaned = (dc or "").strip().lower()
    return f"https://s3api-{cleaned}.runpod.io/" if is_runpod_s3_datacenter(cleaned) else ""


def _pod_has_port_8000(pod: dict[str, Any]) -> bool:
    ports = pod.get("ports")
    if isinstance(ports, str):
        return any(p.strip().startswith("8000") for p in ports.split(","))
    if isinstance(ports, list):
        return any(
            (isinstance(p, str) and p.strip().startswith("8000"))
            or (isinstance(p, dict) and str(p.get("privatePort") or p.get("port") or "") == "8000")
            for p in ports
        )
    return False


def _pod_gpu_label(pod: dict[str, Any]) -> str:
    machine = pod.get("machine")
    if isinstance(machine, dict) and machine.get("gpuDisplayName"):
        return str(machine["gpuDisplayName"])
    gpu = pod.get("gpu")
    if isinstance(gpu, dict):
        if gpu.get("displayName"):
            return str(gpu["displayName"])
        if gpu.get("id"):
            return str(gpu["id"])
    if isinstance(pod.get("gpuDisplayName"), str):
        return pod["gpuDisplayName"]
    return ""


_POD_URL_RE = re.compile(r"^https?://([a-zA-Z0-9]+)-\d+\.proxy\.runpod\.net$", re.IGNORECASE)


def _extract_network_volume_id(obj: dict[str, Any]) -> str:
    mounts = obj.get("mounts")
    if isinstance(mounts, dict):
        network = mounts.get("network")
        if isinstance(network, list):
            fallback_id = ""
            for entry in network:
                if not isinstance(entry, dict):
                    continue
                vid = str(entry.get("volumeId") or entry.get("id") or "").strip()
                if not vid:
                    continue
                if entry.get("path") == "/workspace":
                    return vid
                if not fallback_id:
                    fallback_id = vid
            if fallback_id:
                return fallback_id

    net_vols = obj.get("networkVolumes")
    if isinstance(net_vols, list):
        for entry in net_vols:
            if isinstance(entry, str) and entry.strip():
                return entry.strip()
            if isinstance(entry, dict):
                vid = str(entry.get("id") or entry.get("volumeId") or "").strip()
                if vid:
                    return vid

    direct = obj.get("networkVolumeId")
    if isinstance(direct, str) and direct.strip():
        return direct.strip()
    return ""


def _volume_profiles_path():
    return SETTINGS.storage_dir / "volume_profiles.json"


def _expand_profile_names(profiles: list[str]) -> list[str]:
    out: list[str] = []
    for raw in profiles:
        p = str(raw or "").strip().lower()
        if not p:
            continue
        subs = ["qwen21", "krea2", "pimpmypony"] if p == "qwen-all" else [p]
        for s in subs:
            if s not in out:
                out.append(s)
    return out


def _extract_profiles_from_tags(raw_tags: Any) -> list[str]:
    if not isinstance(raw_tags, list):
        return []
    found: list[str] = []
    for item in raw_tags:
        if isinstance(item, dict):
            key_s = str(item.get("key") or "").strip()
            val_s = str(item.get("value") or "").strip()
            name_s = str(item.get("name") or "").strip()
            if key_s.lower() in {"iviai:profiles", "iviai_profiles"} and val_s:
                found.extend(p.strip() for p in val_s.split(",") if p.strip())
            elif key_s.lower().startswith("iviai:"):
                found.append(key_s.split(":", 1)[1].strip())
            elif val_s.lower().startswith("iviai:"):
                found.append(val_s.split(":", 1)[1].strip())
            elif name_s.lower().startswith("iviai:"):
                found.append(name_s.split(":", 1)[1].strip())
        else:
            name_s = str(item or "").strip()
            if name_s.lower().startswith("iviai:"):
                found.append(name_s.split(":", 1)[1].strip())
    return _expand_profile_names(found)


def load_volume_profiles_map() -> dict[str, dict[str, Any]]:
    path = _volume_profiles_path()
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def get_volume_profiles(volume_id: str, raw_tags: Any = None) -> list[str]:
    vid = (volume_id or "").strip()
    tag_profiles = _extract_profiles_from_tags(raw_tags)
    local_map = load_volume_profiles_map()
    local_entry = local_map.get(vid) if vid else None
    local_profiles = (
        _expand_profile_names(local_entry.get("profiles") or [])
        if isinstance(local_entry, dict)
        else []
    )
    return _expand_profile_names(tag_profiles + local_profiles)


def record_volume_profiles(
    volume_id: str,
    profiles: list[str],
    *,
    replace: bool = False,
) -> list[str]:
    vid = (volume_id or "").strip()
    if not vid:
        return []
    cleaned = _expand_profile_names(profiles)
    if not cleaned:
        return []
    data = load_volume_profiles_map()
    prev = data.get(vid) if isinstance(data.get(vid), dict) else {}
    prev_list = [] if replace else list(prev.get("profiles") or [])
    merged = _expand_profile_names(prev_list + cleaned)
    data[vid] = {
        "profiles": merged,
        "updatedAt": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    path = _volume_profiles_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
        tmp.replace(path)
    except Exception:
        pass
    return merged


async def sync_volume_profile_tags(
    volume_id: str,
    profiles: list[str],
    api_key: str | None = None,
) -> None:
    """Best-effort sync of iviai:profiles / iviai:<profile> tags onto a RunPod Network Volume via /v2/tags."""
    vid = (volume_id or "").strip()
    key = get_runpod_api_key(api_key)
    cleaned = _expand_profile_names(profiles)
    if not vid or not key or not cleaned:
        return
    try:
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=12),
            headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
        ) as session:
            # Official RunPod REST v2 schema: key + value + resources
            await session.post(
                "https://api.runpod.io/v2/tags",
                json={
                    "key": "iviai:profiles",
                    "value": ",".join(cleaned),
                    "resources": [{"id": vid, "type": "NETWORK_VOLUME"}],
                },
            )
    except Exception:
        pass


async def _fetch_network_volumes(session: aiohttp.ClientSession) -> dict[str, dict[str, Any]]:
    async with session.get("https://api.runpod.io/v2/network-volumes") as resp:
        body = await resp.text()
        if not resp.ok:
            raise RuntimeError(f"NetworkVolumes HTTP {resp.status}: {body[:200]}")
        data = json.loads(body)

    items = data if isinstance(data, list) else (
        data.get("networkVolumes")
        if isinstance(data, dict) and isinstance(data.get("networkVolumes"), list)
        else next((v for v in data.values() if isinstance(v, list)), [])
        if isinstance(data, dict) else []
    )
    volumes: dict[str, dict[str, str]] = {}
    for vol in items:
        if not isinstance(vol, dict):
            continue
        vol_id = str(vol.get("id") or "").strip()
        if not vol_id:
            continue
        dc = str(vol.get("dataCenter") or vol.get("dataCenterId") or "").strip().lower()
        volumes[vol_id] = {
            "id": vol_id,
            "name": str(vol.get("name") or "").strip(),
            "datacenter": dc,
            "dataCenterId": str(vol.get("dataCenterId") or vol.get("dataCenter") or "").strip(),
            "size": vol.get("size"),
            "storageTier": vol.get("storageTier"),
            "createdAt": vol.get("createdAt"),
            "s3Supported": is_runpod_s3_datacenter(dc),
            "s3Endpoint": runpod_s3_endpoint_for(dc),
            "profiles": get_volume_profiles(vol_id, vol.get("tags")),
        }
    return volumes


def _extract_scaler_value(
    scaling_obj: dict[str, Any],
    scaler_type: str | None,
    fallback: Any = None,
) -> Any:
    st = str(scaler_type or "").strip().upper()
    if st == "QUEUE_DELAY" and scaling_obj.get("queueDelay") is not None:
        return scaling_obj["queueDelay"]
    if st == "REQUEST_COUNT" and scaling_obj.get("requestCount") is not None:
        return scaling_obj["requestCount"]
    for key in ("queueDelay", "requestCount", "value"):
        if scaling_obj.get(key) is not None:
            return scaling_obj[key]
    return fallback


async def _fetch_serverless(session: aiohttp.ClientSession) -> list[dict[str, Any]]:
    async with session.get("https://api.runpod.io/v2/serverless") as resp:
        body = await resp.text()
        if not resp.ok:
            raise RuntimeError(f"Serverless HTTP {resp.status}: {body[:200]}")
        data = json.loads(body)
    items = data if isinstance(data, list) else next(
        (v for v in data.values() if isinstance(v, list)), [])
    endpoints: list[dict[str, Any]] = []
    for ep in items:
        if not isinstance(ep, dict) or not ep.get("id"):
            continue
        dc_ids = ep.get("dataCenterIds")
        dc = (
            str(dc_ids[0]).strip().lower()
            if isinstance(dc_ids, list) and dc_ids and isinstance(dc_ids[0], str)
            else ""
        )
        workers_obj = ep.get("workers") if isinstance(ep.get("workers"), dict) else {}
        scaling_obj = ep.get("scaling") if isinstance(ep.get("scaling"), dict) else {}
        idle_timeout = workers_obj.get("idleTimeout") if "idleTimeout" in workers_obj else ep.get("idleTimeout")
        exec_timeout = ep.get("timeout") if ep.get("timeout") is not None else ep.get("executionTimeout")
        scaler_type = scaling_obj.get("type") if "type" in scaling_obj else ep.get("scalerType")
        scaler_value = _extract_scaler_value(scaling_obj, scaler_type, ep.get("scalerValue"))
        endpoints.append({
            "id": ep.get("id", ""),
            "name": ep.get("name", ""),
            "gpus": ",".join(ep.get("gpu", {}).get("pools") or []),
            "workers": workers_obj.get("max"),
            "workersMin": workers_obj.get("min"),
            "idleTimeout": idle_timeout,
            "executionTimeout": exec_timeout,
            "scalerType": scaler_type,
            "scalerValue": scaler_value,
            "flashboot": ep.get("flashboot"),
            "createdAt": ep.get("createdAt", ""),
            "kind": "serverless",
            "networkVolumeId": _extract_network_volume_id(ep),
            "datacenter": dc,
        })
    return endpoints


async def _fetch_pods(session: aiohttp.ClientSession, include_stopped: bool = False) -> list[dict[str, Any]]:
    async with session.get("https://api.runpod.io/v2/pods") as pods_resp:
        body = await pods_resp.text()
        if not pods_resp.ok:
            raise RuntimeError(f"Pods HTTP {pods_resp.status}: {body[:200]}")
        pods_data = json.loads(body)

    pod_items = pods_data if isinstance(pods_data, list) else (
        pods_data.get("pods")
        if isinstance(pods_data, dict) and isinstance(pods_data.get("pods"), list)
        else next((v for v in pods_data.values() if isinstance(v, list)), [])
        if isinstance(pods_data, dict) else []
    )
    ingest_pods_env(pod_items)
    pods: list[dict[str, Any]] = []
    for pod in pod_items:
        if not isinstance(pod, dict):
            continue
        pod_id = pod.get("id")
        if not pod_id:
            continue
        status = pod.get("status") or pod.get("desiredStatus")
        has_port_8000 = _pod_has_port_8000(pod)
        if not include_stopped and status != "RUNNING" and not (status is None and has_port_8000):
            continue
        gpu_info = pod.get("gpu") if isinstance(pod.get("gpu"), dict) else {}
        gpu_count = pod.get("gpuCount") or gpu_info.get("count") or 1
        pods.append({
            "id": f"https://{pod_id}-8000.proxy.runpod.net",
            "podId": str(pod_id),
            "name": pod.get("name") or pod_id,
            "gpus": _pod_gpu_label(pod),
            "workers": gpu_count,
            "gpuCount": gpu_count,
            "costPerHr": pod.get("costPerHr") if pod.get("costPerHr") is not None else pod.get("cost"),
            "stopAt": pod.get("stopAt"),
            "lastStartedAt": pod.get("lastStartedAt") or pod.get("startedAt"),
            "uptimeSeconds": pod.get("uptimeSeconds"),
            "createdAt": pod.get("createdAt") or pod.get("startedAt") or pod.get("lastStartedAt") or "",
            "kind": "pod",
            "status": status or "RUNNING",
            "port8000": has_port_8000,
            "networkVolumeId": _extract_network_volume_id(pod),
            "datacenter": str(pod.get("dataCenterId") or "").strip().lower(),
        })
    return pods


async def list_endpoints_with_warnings(
    api_key: str | None = None,
    *,
    include_stopped: bool = False,
) -> tuple[list[dict[str, Any]], list[str]]:
    """List serverless endpoints and Pods independently, returning (endpoints, warnings)."""
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        pod_coro = _fetch_pods(session, include_stopped=True) if include_stopped else _fetch_pods(session)
        sv_res, pod_res, vol_res = await asyncio.gather(
            _fetch_serverless(session),
            pod_coro,
            _fetch_network_volumes(session),
            return_exceptions=True,
        )

    endpoints: list[dict[str, Any]] = []
    warnings: list[str] = []

    if isinstance(sv_res, BaseException):
        warnings.append(str(sv_res))
    else:
        endpoints.extend(sv_res)

    if isinstance(pod_res, BaseException):
        warnings.append(str(pod_res))
    else:
        endpoints.extend(pod_res)

    if isinstance(sv_res, BaseException) and isinstance(pod_res, BaseException):
        raise RuntimeError(f"RunPod lookup failed ({sv_res}; {pod_res})")

    if isinstance(vol_res, dict):
        for ep in endpoints:
            vol_id = ep.get("networkVolumeId") or ""
            vol = vol_res.get(vol_id)
            if vol:
                if vol.get("datacenter"):
                    ep["datacenter"] = vol["datacenter"]
                if vol.get("name"):
                    ep["networkVolumeName"] = vol["name"]

    return endpoints, warnings


def _extract_pod_id(value: str) -> str:
    m = _POD_URL_RE.match(value.strip().rstrip("/"))
    return m.group(1).lower() if m else ""


async def detect_endpoint_storage(
    endpoint_id: str,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Resolve network volume ID and datacenter for the given Endpoint ID or Pod URL."""
    target = endpoint_id.strip().rstrip("/")
    endpoints, warnings = await list_endpoints_with_warnings(api_key)
    target_pod_id = _extract_pod_id(target) or target.lower()

    matched: dict[str, Any] | None = None
    for ep in endpoints:
        ep_id = str(ep.get("id") or "").strip().rstrip("/")
        if ep_id == target:
            matched = ep
            break
        ep_pod_id = _extract_pod_id(ep_id)
        if ep_pod_id and ep_pod_id == target_pod_id:
            matched = ep
            break

    if matched is None:
        return {
            "found": False,
            "endpointId": target,
            "networkVolumeId": "",
            "networkVolumeName": "",
            "datacenter": "",
            "workers": None,
            "workersMin": None,
            "warnings": warnings,
        }

    return {
        "found": True,
        "endpointId": matched["id"],
        "endpointName": matched.get("name", ""),
        "kind": matched.get("kind", ""),
        "networkVolumeId": matched.get("networkVolumeId", ""),
        "networkVolumeName": matched.get("networkVolumeName", ""),
        "datacenter": matched.get("datacenter", ""),
        "s3Supported": is_runpod_s3_datacenter(matched.get("datacenter")),
        "s3Endpoint": runpod_s3_endpoint_for(matched.get("datacenter")),
        "workers": matched.get("workers"),
        "workersMin": matched.get("workersMin"),
        "idleTimeout": matched.get("idleTimeout"),
        "executionTimeout": matched.get("executionTimeout"),
        "scalerType": matched.get("scalerType"),
        "scalerValue": matched.get("scalerValue"),
        "flashboot": matched.get("flashboot"),
        "podId": matched.get("podId"),
        "status": matched.get("status"),
        "costPerHr": matched.get("costPerHr"),
        "stopAt": matched.get("stopAt"),
        "warnings": warnings,
    }


async def get_serverless_platform_health(
    endpoint_id: str,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Query free RunPod platform health (GET /v2/{id}/health) without waking cold workers."""
    target = (endpoint_id or "").strip().rstrip("/")
    if not target:
        raise ValueError("Endpoint ID not set")
    if is_direct_url(target):
        raise ValueError("Platform health is only supported for RunPod Serverless endpoints, not Pod URLs.")

    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")

    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=10),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        async with session.get(f"https://api.runpod.ai/v2/{target}/health") as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"RunPod platform health HTTP {resp.status}: {body[:240]}")
            data = json.loads(body) if body else {}

    workers_raw = data.get("workers") if isinstance(data.get("workers"), dict) else {}
    jobs_raw = data.get("jobs") if isinstance(data.get("jobs"), dict) else {}
    return {
        "kind": "serverless",
        "endpointId": target,
        "reachable": True,
        "workers": {
            "idle": int(workers_raw.get("idle") or 0),
            "initializing": int(workers_raw.get("initializing") or 0),
            "ready": int(workers_raw.get("ready") or 0),
            "running": int(workers_raw.get("running") or 0),
            "throttled": int(workers_raw.get("throttled") or 0),
        },
        "jobs": {
            "inQueue": int(jobs_raw.get("inQueue") or 0),
            "inProgress": int(jobs_raw.get("inProgress") or 0),
            "completed": int(jobs_raw.get("completed") or 0),
            "failed": int(jobs_raw.get("failed") or 0),
            "retried": int(jobs_raw.get("retried") or 0),
        },
    }


async def update_serverless_config(
    endpoint_id: str,
    *,
    workers_min: int | None = None,
    workers_max: int | None = None,
    idle_timeout: int | None = None,
    execution_timeout: int | None = None,
    scaler_type: str | None = None,
    scaler_value: int | None = None,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Update scaling/timeout config on a RunPod Serverless endpoint via REST API v2."""
    target = (endpoint_id or "").strip().rstrip("/")
    if not target:
        raise ValueError("Endpoint ID not set")
    if is_direct_url(target):
        raise ValueError("Remote worker scaling is only supported for RunPod Serverless endpoints, not Pod URLs.")

    workers_patch: dict[str, Any] = {}
    scaling_patch: dict[str, Any] = {}
    payload: dict[str, Any] = {}

    if workers_min is not None:
        wmin = int(workers_min)
        if wmin < 0 or wmin > 50:
            raise ValueError("workers_min must be between 0 and 50")
        workers_patch["min"] = wmin
    if workers_max is not None:
        wmax = int(workers_max)
        if wmax < 0 or wmax > 50:
            raise ValueError("workers_max must be between 0 and 50")
        workers_patch["max"] = wmax
    if workers_min is not None and workers_max is not None and int(workers_min) > int(workers_max):
        raise ValueError("workers_min cannot be greater than workers_max")
    if idle_timeout is not None:
        it_val = int(idle_timeout)
        if it_val < 1 or it_val > 3600:
            raise ValueError("idle_timeout must be between 1 and 3600 seconds")
        workers_patch["idleTimeout"] = it_val
    if execution_timeout is not None:
        et_val = int(execution_timeout)
        if et_val < 10000 or et_val > 86400000:
            raise ValueError("execution_timeout must be between 10000 and 86400000 ms")
        payload["timeout"] = et_val
    if (scaler_type is None) != (scaler_value is None):
        raise ValueError("scaler_type and scaler_value must be provided together")
    if scaler_type is not None and scaler_value is not None:
        st_val = str(scaler_type).strip().upper()
        if st_val not in _VALID_SCALER_TYPES:
            raise ValueError("scaler_type must be QUEUE_DELAY or REQUEST_COUNT")
        sv_val = int(scaler_value)
        if sv_val < 1:
            raise ValueError("scaler_value must be >= 1")
        scaling_patch["type"] = st_val
        if st_val == "QUEUE_DELAY":
            scaling_patch["queueDelay"] = sv_val
        else:
            scaling_patch["requestCount"] = sv_val

    if workers_patch:
        payload["workers"] = workers_patch
    if scaling_patch:
        payload["scaling"] = scaling_patch
    if not payload:
        raise ValueError("At least one configuration field must be provided")

    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")

    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={
            "Authorization": f"Bearer {key}",
            "Content-Type": "application/json",
        },
    ) as session:
        async with session.patch(
            f"https://api.runpod.io/v2/serverless/{target}",
            json=payload,
        ) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"RunPod serverless config update HTTP {resp.status}: {body[:240]}")

    parsed: dict[str, Any] = {}
    if body:
        try:
            raw = json.loads(body)
            if isinstance(raw, dict):
                parsed = raw
        except json.JSONDecodeError:
            parsed = {}

    w_res = parsed.get("workers") if isinstance(parsed.get("workers"), dict) else {}
    s_res = parsed.get("scaling") if isinstance(parsed.get("scaling"), dict) else {}
    actual_max = w_res.get("max") if "max" in w_res else parsed.get("workersMax", workers_max)
    actual_min = w_res.get("min") if "min" in w_res else parsed.get("workersMin", workers_min)
    actual_idle = w_res.get("idleTimeout") if "idleTimeout" in w_res else parsed.get("idleTimeout", idle_timeout)
    actual_exec = parsed.get("timeout") if parsed.get("timeout") is not None else parsed.get("executionTimeout", execution_timeout)
    actual_st = s_res.get("type") if "type" in s_res else parsed.get("scalerType", scaler_type)
    actual_sv = _extract_scaler_value(s_res, actual_st, parsed.get("scalerValue", scaler_value))

    return {
        "endpointId": target,
        "workersMax": int(actual_max) if actual_max is not None else None,
        "workersMin": int(actual_min) if actual_min is not None else None,
        "idleTimeout": int(actual_idle) if actual_idle is not None else None,
        "executionTimeout": int(actual_exec) if actual_exec is not None else None,
        "scalerType": actual_st,
        "scalerValue": int(actual_sv) if actual_sv is not None else None,
    }


async def update_serverless_workers(
    endpoint_id: str,
    workers_max: int,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Update workers.max on a RunPod Serverless endpoint via REST API v2."""
    workers_int = int(workers_max)
    if workers_int < 1 or workers_int > 50:
        raise ValueError("workers_max must be between 1 and 50")
    res = await update_serverless_config(endpoint_id, workers_max=workers_int, api_key=api_key)
    return {
        "endpointId": res["endpointId"],
        "workersMax": int(res["workersMax"]),
        "workersMin": res["workersMin"],
    }


async def purge_serverless_queue(
    endpoint_id: str,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Purge all queued jobs on a RunPod Serverless endpoint."""
    target = (endpoint_id or "").strip().rstrip("/")
    if not target:
        raise ValueError("Endpoint ID not set")
    if is_direct_url(target):
        raise ValueError("Queue purge is only supported for RunPod Serverless endpoints, not Pod URLs.")

    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")

    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=15),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        async with session.post(f"https://api.runpod.ai/v2/{target}/purge-queue") as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"RunPod purge-queue HTTP {resp.status}: {body[:240]}")
            data = json.loads(body) if body else {}

    return {
        "endpointId": target,
        "removed": int(data.get("removed") or 0) if isinstance(data, dict) else 0,
        "status": str(data.get("status") or "completed") if isinstance(data, dict) else "completed",
    }


def _resolve_pod_id(pod_id_or_url: str) -> str:
    raw = (pod_id_or_url or "").strip().rstrip("/")
    if not raw:
        raise ValueError("Pod ID not set")
    extracted = _extract_pod_id(raw)
    if extracted:
        return extracted
    if is_direct_url(raw):
        raise ValueError("Could not extract Pod ID from URL")
    return raw


async def pod_lifecycle_action(
    pod_id_or_url: str,
    action: str,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Execute a lifecycle action (start, stop, restart) on a RunPod Pod."""
    act = (action or "").strip().lower()
    if act not in _VALID_POD_ACTIONS:
        raise ValueError("action must be one of: start, stop, restart")
    pod_id = _resolve_pod_id(pod_id_or_url)

    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")

    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={
            "Authorization": f"Bearer {key}",
            "Content-Type": "application/json",
        },
    ) as session:
        async with session.post(
            f"https://api.runpod.io/v2/pods/{pod_id}/action",
            json={"action": act},
        ) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"RunPod pod {act} HTTP {resp.status}: {body[:240]}")
            data = json.loads(body) if body else {}

    return {
        "podId": pod_id,
        "action": act,
        "status": data.get("status") or data.get("desiredStatus") or "",
    }


async def update_pod_config(
    pod_id_or_url: str,
    *,
    name: str | None = None,
    stop_at: Any = _UNSET,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Update mutable Pod configuration (name, stopAt) via REST API v2."""
    pod_id = _resolve_pod_id(pod_id_or_url)
    payload: dict[str, Any] = {}
    if name is not None:
        trimmed = name.strip()
        if not trimmed:
            raise ValueError("name cannot be empty")
        payload["name"] = trimmed
    if stop_at is not _UNSET:
        if stop_at is None or stop_at == "":
            payload["stopAt"] = None
        else:
            raw_dt = str(stop_at).strip()
            try:
                dt.datetime.fromisoformat(raw_dt.replace("Z", "+00:00"))
            except ValueError as exc:
                raise ValueError("stop_at must be a valid RFC 3339 timestamp") from exc
            payload["stopAt"] = raw_dt
    if not payload:
        raise ValueError("At least one Pod field (name or stop_at) must be provided")

    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")

    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={
            "Authorization": f"Bearer {key}",
            "Content-Type": "application/json",
        },
    ) as session:
        async with session.patch(
            f"https://api.runpod.io/v2/pods/{pod_id}",
            json=payload,
        ) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"RunPod pod update HTTP {resp.status}: {body[:240]}")
            data = json.loads(body) if body else {}

    return {
        "podId": pod_id,
        "name": data.get("name") if isinstance(data, dict) else name,
        "stopAt": data.get("stopAt") if isinstance(data, dict) and "stopAt" in data else payload.get("stopAt"),
    }


async def list_endpoints(
    api_key: str | None = None,
    *,
    include_stopped: bool = False,
) -> list[dict[str, Any]]:
    """List the account's serverless endpoints and Pods. Lets the UI
    fill in endpoint ids or Pod URLs instead of asking the user to copy them."""
    endpoints, _ = await list_endpoints_with_warnings(api_key, include_stopped=include_stopped)
    return endpoints


async def _pod_http_request(
    method: str,
    target_url: str,
    path: str,
    *,
    api_key: str | None = None,
    timeout: aiohttp.ClientTimeout | None = None,
    **kwargs,
) -> tuple[int, str]:
    """Send an authenticated HTTP request to a Pod URL using its dedicated per-Pod token.

    Retries once on HTTP 401 by refreshing env.POD_API_KEY from api.runpod.io.
    Never sends the RunPod account API key to the Pod.
    """
    base = target_url.strip().rstrip("/")
    token = await resolve_pod_token(base, api_key=api_key)
    req_timeout = timeout or aiohttp.ClientTimeout(total=15)
    for attempt in range(2):
        headers = pod_auth_headers(token)
        async with aiohttp.ClientSession(timeout=req_timeout, headers=headers) as session:
            async with session.request(method, f"{base}{path}", **kwargs) as resp:
                body = await resp.text()
                if resp.status == 401 and attempt == 0 and extract_runpod_pod_id(base):
                    refreshed = await resolve_pod_token(base, api_key=api_key, force_refresh=True)
                    if refreshed != token:
                        token = refreshed
                        continue
                return resp.status, body
    return 401, "Unauthorized"


async def free_pod_vram(
    endpoint_id: str,
    *,
    unload_models: bool = True,
    free_memory: bool = True,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Send POST /free to a Pod worker to release VRAM."""
    target = (endpoint_id or "").strip().rstrip("/")
    if not target or not is_direct_url(target):
        raise ValueError("free_pod_vram is only supported for Pod URLs.")
    status, body = await _pod_http_request(
        "POST",
        target,
        "/free",
        api_key=api_key,
        timeout=aiohttp.ClientTimeout(total=15),
        json={"unload_models": unload_models, "free_memory": free_memory},
    )
    if not (200 <= status < 300):
        raise RuntimeError(f"Pod /free HTTP {status}: {body[:240]}")
    return json.loads(body) if body else {"freed": True}


def _parse_log_line(raw: str) -> str:
    s = raw.strip()
    if not s or s.startswith(":") or s.startswith("id:") or s.startswith("event:") or s.startswith("retry:"):
        return ""
    if s.startswith("data:"):
        s = s[5:].strip()
    if not s:
        return ""
    if s.startswith("{"):
        try:
            obj = json.loads(s)
            if isinstance(obj, dict):
                line = obj.get("line") or obj.get("message") or obj.get("msg")
                if line is not None:
                    ts = obj.get("ts") or obj.get("timestamp") or ""
                    return f"[{ts}] {line}" if ts else str(line)
        except Exception:
            pass
    return s


async def _fetch_v2_log_snapshot(
    url: str,
    api_key: str,
    tail: int = 200,
    max_wait_s: float = 2.5,
) -> list[str]:
    """Read recent log lines from a RunPod REST v2 log endpoint (JSON, text, or SSE)."""
    lines: list[str] = []
    timeout = aiohttp.ClientTimeout(total=10, sock_read=max_wait_s)
    async with aiohttp.ClientSession(timeout=timeout, headers={"Authorization": f"Bearer {api_key}"}) as session:
        async with session.get(url) as resp:
            if not resp.ok:
                body = await resp.text()
                raise RuntimeError(f"RunPod logs HTTP {resp.status}: {body[:240]}")
            ctype = (resp.headers.get("Content-Type") or "").lower()
            if "text/event-stream" in ctype or "ndjson" in ctype:
                deadline = time.monotonic() + max_wait_s
                try:
                    async for raw in resp.content:
                        parsed = _parse_log_line(raw.decode("utf-8", errors="replace"))
                        if parsed:
                            lines.append(parsed)
                        if len(lines) >= max(tail, 500) or time.monotonic() >= deadline:
                            break
                except (asyncio.TimeoutError, aiohttp.ClientError):
                    pass
            else:
                body = await resp.text()
                try:
                    data = json.loads(body)
                    if isinstance(data, dict) and isinstance(data.get("lines"), list):
                        lines = [str(x) for x in data["lines"]]
                    elif isinstance(data, list):
                        for item in data:
                            parsed = _parse_log_line(json.dumps(item) if isinstance(item, dict) else str(item))
                            if parsed:
                                lines.append(parsed)
                    else:
                        lines = [l for l in body.splitlines() if l.strip()]
                except Exception:
                    lines = [p for l in body.splitlines() if (p := _parse_log_line(l))]
    return lines[-int(tail):] if tail > 0 else lines


async def get_pod_logs(
    endpoint_id: str,
    *,
    tail: int = 200,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Fetch sanitized log tail and prep status from a Pod worker, with RunPod v2 fallback."""
    target = (endpoint_id or "").strip().rstrip("/")
    if not target or not is_direct_url(target):
        raise ValueError("get_pod_logs is only supported for Pod URLs.")
    primary_err: Exception | None = None
    try:
        status, body = await _pod_http_request(
            "GET",
            target,
            f"/logs?tail={int(tail)}",
            api_key=api_key,
            timeout=aiohttp.ClientTimeout(total=10),
        )
        if 200 <= status < 300:
            return json.loads(body) if body else {"lines": []}
        primary_err = RuntimeError(f"Pod /logs HTTP {status}: {body[:240]}")
    except Exception as exc:
        primary_err = exc

    pod_id = _extract_pod_id(target)
    acct_key = get_runpod_api_key(api_key)
    if pod_id and acct_key:
        try:
            v2_lines = await _fetch_v2_log_snapshot(
                f"https://api.runpod.io/v2/pods/{pod_id}/logs",
                acct_key,
                tail=tail,
            )
            return {"lines": v2_lines, "prep": None, "source": "runpod_v2"}
        except Exception:
            pass
    raise RuntimeError(str(primary_err or "Failed to fetch pod logs"))


async def list_serverless_workers(
    endpoint_id: str,
    *,
    api_key: str | None = None,
) -> list[dict[str, Any]]:
    """List workers for a RunPod Serverless endpoint via REST v2."""
    target = (endpoint_id or "").strip().rstrip("/")
    if not target or is_direct_url(target):
        raise ValueError("list_serverless_workers requires a Serverless endpoint ID.")
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=15),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        async with session.get(f"https://api.runpod.io/v2/serverless/{target}/workers") as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Serverless workers HTTP {resp.status}: {body[:240]}")
            data = json.loads(body) if body else []
    items = data if isinstance(data, list) else (
        data.get("workers") or data.get("data") or []
        if isinstance(data, dict) else []
    )
    workers: list[dict[str, Any]] = []
    for w in items:
        if not isinstance(w, dict):
            continue
        wid = str(w.get("id") or w.get("workerId") or "").strip()
        if not wid:
            continue
        workers.append({
            "id": wid,
            "status": str(w.get("status") or w.get("state") or "UNKNOWN"),
            "gpuType": str(w.get("gpuType") or w.get("gpuTypeId") or (w.get("gpu") or {}).get("displayName") or ""),
            "startedAt": str(w.get("startedAt") or w.get("createdAt") or ""),
        })
    return workers


async def get_serverless_worker_logs(
    endpoint_id: str,
    worker_id: str,
    *,
    tail: int = 200,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Fetch recent logs for a specific Serverless worker via REST v2."""
    ep = (endpoint_id or "").strip().rstrip("/")
    wid = (worker_id or "").strip()
    if not ep or not wid:
        raise ValueError("endpoint_id and worker_id are required.")
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    lines = await _fetch_v2_log_snapshot(
        f"https://api.runpod.io/v2/serverless/{ep}/workers/{wid}/logs",
        key,
        tail=tail,
    )
    return {"lines": lines, "workerId": wid, "endpointId": ep}


async def stream_serverless_worker_logs(
    endpoint_id: str,
    worker_id: str,
    *,
    api_key: str | None = None,
):
    """Yield parsed log lines from RunPod REST v2 Serverless worker logs SSE stream."""
    ep = (endpoint_id or "").strip().rstrip("/")
    wid = (worker_id or "").strip()
    key = get_runpod_api_key(api_key)
    if not ep or not wid or not key:
        return
    url = f"https://api.runpod.io/v2/serverless/{ep}/workers/{wid}/logs"
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=None, sock_read=300),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        async with session.get(url) as resp:
            if not resp.ok:
                return
            async for raw in resp.content:
                parsed = _parse_log_line(raw.decode("utf-8", errors="replace"))
                if parsed:
                    yield parsed


async def trigger_pod_model_update(
    endpoint_id: str,
    options: dict[str, Any],
    *,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Trigger update-models.sh on a writable Pod worker."""
    target = (endpoint_id or "").strip().rstrip("/")
    if not target or not is_direct_url(target):
        raise ValueError("trigger_pod_model_update is only supported for Pod URLs.")
    status, body = await _pod_http_request(
        "POST",
        target,
        "/maintenance/update-models",
        api_key=api_key,
        timeout=aiohttp.ClientTimeout(total=20),
        json=options,
    )
    if status == 409:
        raise ValueError(body[:240] or "Volume is read-only")
    if not (200 <= status < 300):
        raise RuntimeError(f"Pod maintenance HTTP {status}: {body[:240]}")
    return json.loads(body) if body else {"started": True}


async def get_pod_maintenance_status(
    endpoint_id: str,
    *,
    api_key: str | None = None,
) -> dict[str, Any]:
    target = (endpoint_id or "").strip().rstrip("/")
    if not target or not is_direct_url(target):
        raise ValueError("get_pod_maintenance_status is only supported for Pod URLs.")
    status, body = await _pod_http_request(
        "GET",
        target,
        "/maintenance/status",
        api_key=api_key,
        timeout=aiohttp.ClientTimeout(total=10),
    )
    if not (200 <= status < 300):
        raise RuntimeError(f"Pod maintenance status HTTP {status}: {body[:240]}")
    return json.loads(body) if body else {}


async def list_network_volumes(api_key: str | None = None) -> list[dict[str, Any]]:
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        vols = await _fetch_network_volumes(session)
        return list(vols.values())


async def create_network_volume(
    name: str,
    size_gb: int,
    datacenter_id: str,
    storage_tier: str = "STANDARD",
    api_key: str | None = None,
) -> dict[str, Any]:
    if int(size_gb) < 10 or int(size_gb) > 4096:
        raise ValueError("RunPod Network Volume size must be between 10 and 4096 GB")
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    payload: dict[str, Any] = {
        "name": name.strip(),
        "size": int(size_gb),
        "dataCenter": datacenter_id.strip().upper(),
    }
    if storage_tier and storage_tier.strip().upper() in {"STANDARD", "HIGH_PERFORMANCE"}:
        payload["type"] = storage_tier.strip().upper()
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    ) as session:
        async with session.post("https://api.runpod.io/v2/network-volumes", json=payload) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Create volume HTTP {resp.status}: {body[:240]}")
            return json.loads(body) if body else payload


async def update_network_volume(
    volume_id: str,
    *,
    name: str | None = None,
    size_gb: int | None = None,
    api_key: str | None = None,
) -> dict[str, Any]:
    vid = (volume_id or "").strip()
    if not vid:
        raise ValueError("volume_id is required")
    payload: dict[str, Any] = {}
    if name is not None and name.strip():
        payload["name"] = name.strip()
    if size_gb is not None:
        sz = int(size_gb)
        if sz < 10 or sz > 4096:
            raise ValueError("RunPod Network Volume size must be between 10 and 4096 GB")
        payload["size"] = sz
    if not payload:
        raise ValueError("At least one of name or size_gb must be provided")
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    ) as session:
        async with session.patch(
            f"https://api.runpod.io/v2/network-volumes/{vid}",
            json=payload,
        ) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Update volume HTTP {resp.status}: {body[:240]}")
            return json.loads(body) if body else {"id": vid, **payload}


async def delete_network_volume(
    volume_id: str,
    api_key: str | None = None,
) -> dict[str, Any]:
    vid = (volume_id or "").strip()
    if not vid:
        raise ValueError("volume_id is required")
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        async with session.delete(f"https://api.runpod.io/v2/network-volumes/{vid}") as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Delete volume HTTP {resp.status}: {body[:240]}")
            return json.loads(body) if body else {"id": vid, "deleted": True}


async def list_global_volumes(api_key: str | None = None) -> list[dict[str, Any]]:
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        async with session.get("https://api.runpod.io/v2/global-volumes") as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"GlobalVolumes HTTP {resp.status}: {body[:240]}")
            data = json.loads(body) if body else []
    items = data if isinstance(data, list) else (
        data.get("globalVolumes") or data.get("volumes") or data.get("data") or []
        if isinstance(data, dict) else []
    )
    out: list[dict[str, Any]] = []
    for vol in items:
        if not isinstance(vol, dict) or not vol.get("id"):
            continue
        out.append({
            "id": str(vol["id"]).strip(),
            "name": str(vol.get("name") or "").strip(),
            "sizeBytes": vol.get("sizeBytes") or vol.get("usedBytes"),
            "createdAt": vol.get("createdAt") or "",
        })
    return out


async def create_global_volume(name: str, api_key: str | None = None) -> dict[str, Any]:
    cleaned = (name or "").strip()
    if not cleaned:
        raise ValueError("Global volume name is required")
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    payload = {"name": cleaned}
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    ) as session:
        async with session.post("https://api.runpod.io/v2/global-volumes", json=payload) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Create global volume HTTP {resp.status}: {body[:240]}")
            return json.loads(body) if body else payload


async def update_global_volume(volume_id: str, name: str, api_key: str | None = None) -> dict[str, Any]:
    vid = (volume_id or "").strip()
    cleaned = (name or "").strip()
    if not vid or not cleaned:
        raise ValueError("volume_id and name are required")
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    payload = {"name": cleaned}
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    ) as session:
        async with session.patch(
            f"https://api.runpod.io/v2/global-volumes/{vid}",
            json=payload,
        ) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Update global volume HTTP {resp.status}: {body[:240]}")
            return json.loads(body) if body else {"id": vid, **payload}


async def delete_global_volume(volume_id: str, api_key: str | None = None) -> dict[str, Any]:
    vid = (volume_id or "").strip()
    if not vid:
        raise ValueError("volume_id is required")
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        async with session.delete(f"https://api.runpod.io/v2/global-volumes/{vid}") as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Delete global volume HTTP {resp.status}: {body[:240]}")
            return json.loads(body) if body else {"id": vid, "deleted": True}


def _inject_download_acceleration_env(env: dict[str, Any] | None) -> dict[str, Any]:
    """Inject configured HF/GitHub tokens and HF transfer acceleration flags into container env."""
    out = {str(k): str(v) for k, v in (env or {}).items()}
    hf_tok = (getattr(SETTINGS, "hf_token", "") or "").strip()
    gh_tok = (getattr(SETTINGS, "github_token", "") or "").strip()
    if hf_tok and not out.get("HF_TOKEN"):
        out["HF_TOKEN"] = hf_tok
    if gh_tok and not out.get("GITHUB_TOKEN"):
        out["GITHUB_TOKEN"] = gh_tok
    if getattr(SETTINGS, "hf_fast_transfer", True):
        out.setdefault("HF_HUB_ENABLE_HF_TRANSFER", "1")
        out.setdefault("HF_HUB_DISABLE_XET", "1")
    return out


def _inject_pod_runtime_env(
    env: dict[str, Any] | None,
    *,
    api_key: str | None = None,
    include_pod_api_key: bool = False,
) -> dict[str, Any]:
    """Inject download acceleration, a random per-Pod POD_API_KEY (never RUNPOD_API_KEY), and S3 offload env vars."""
    out = _inject_download_acceleration_env(env)
    if include_pod_api_key and not out.get("POD_API_KEY"):
        out["POD_API_KEY"] = generate_pod_token()

    s3_mode = (getattr(SETTINGS, "runpod_s3_mode", "off") or "off").strip().lower()
    if s3_mode != "off":
        s3_ep = (getattr(SETTINGS, "runpod_s3_endpoint", "") or "").strip()
        s3_bkt = (getattr(SETTINGS, "runpod_s3_bucket", "") or "").strip()
        s3_id = (getattr(SETTINGS, "runpod_s3_access_id", "") or "").strip()
        s3_sec = (getattr(SETTINGS, "runpod_s3_access_secret", "") or "").strip()
        s3_reg = (getattr(SETTINGS, "runpod_s3_region", "") or "").strip()
        if s3_ep and s3_bkt and s3_id and s3_sec:
            out.setdefault("S3_ENDPOINT_URL", s3_ep)
            out.setdefault("S3_BUCKET_NAME", s3_bkt)
            out.setdefault("S3_ACCESS_KEY_ID", s3_id)
            out.setdefault("S3_SECRET_ACCESS_KEY", s3_sec)
            if s3_reg:
                out.setdefault("S3_REGION", s3_reg)
    return out


def _normalize_pod_create_spec(spec: dict[str, Any], api_key: str | None = None) -> dict[str, Any]:
    """Normalize a Pod creation spec to RunPod REST API v2 (CreatePodRequest)."""
    out = dict(spec)
    # Strip legacy/internal fields not accepted by POST /v2/pods (unevaluatedProperties: false)
    out.pop("maintenance", None)
    image_name = out.pop("imageName", None)
    if not out.get("image") and image_name:
        out["image"] = str(image_name).strip()

    compute_type = str(out.pop("computeType", "") or "").strip().upper()
    cpu_flavor_ids = out.pop("cpuFlavorIds", None)
    gpu_type_ids = out.pop("gpuTypeIds", None)
    gpu_count = out.pop("gpuCount", None)
    net_vol_id = out.pop("networkVolumeId", None)

    if "cpu" not in out and (compute_type == "CPU" or cpu_flavor_ids):
        cid = "cpu3c"
        if isinstance(cpu_flavor_ids, list) and cpu_flavor_ids:
            cid = str(cpu_flavor_ids[0]).strip() or cid
        out["cpu"] = {"id": cid, "vcpuCount": 2}
    elif isinstance(out.get("cpu"), dict):
        cpu_obj = dict(out["cpu"])
        cpu_obj["id"] = str(cpu_obj.get("id") or "cpu3c").strip()
        vcpu = int(cpu_obj.get("vcpuCount") or 2)
        cpu_obj["vcpuCount"] = max(2, vcpu)
        out["cpu"] = cpu_obj

    if "cpu" in out:
        out.pop("gpu", None)
    elif "gpu" not in out and gpu_type_ids:
        gid = str(gpu_type_ids[0]).strip() if isinstance(gpu_type_ids, list) and gpu_type_ids else "NVIDIA RTX A6000"
        out["gpu"] = {"id": gid, "count": max(1, int(gpu_count or 1))}

    if "mounts" not in out and net_vol_id:
        out["mounts"] = {
            "network": [{"volumeId": str(net_vol_id).strip(), "path": "/workspace"}],
        }

    # RunPod POST /v2/pods requires `disk` (container disk in GB) when `templateId` is omitted.
    if not out.get("templateId"):
        raw_disk = out.get("disk")
        try:
            disk_gb = int(raw_disk) if raw_disk is not None else 0
        except (TypeError, ValueError):
            disk_gb = 0
        if disk_gb < 1:
            default_gpu_disk = max(5, int(getattr(SETTINGS, "runpod_default_container_disk_gb", 15) or 15))
            out["disk"] = 10 if "cpu" in out else default_gpu_disk
        else:
            out["disk"] = disk_gb

    image_ref = str(out.get("image") or "").strip()
    if isinstance(out.get("gpu"), dict) and _is_iviai_server_image(image_ref):
        gpu_obj = dict(out["gpu"])
        if not gpu_obj.get("minCudaVersion") and not gpu_obj.get("allowedCudaVersions"):
            gpu_obj["minCudaVersion"] = "13.0"
        out["gpu"] = gpu_obj

    reg_id = (getattr(SETTINGS, "runpod_registry_id", "") or "").strip()
    if reg_id and not out.get("registry"):
        out["registry"] = reg_id

    is_iviai_pod = _is_iviai_server_image(image_ref) or ("gpu" in out)
    runtime_env = _inject_pod_runtime_env(
        out.get("env") if isinstance(out.get("env"), dict) else None,
        api_key=api_key,
        include_pod_api_key=is_iviai_pod,
    )
    if runtime_env:
        out["env"] = runtime_env

    return out


def _normalize_serverless_create_spec(spec: dict[str, Any]) -> dict[str, Any]:
    """Normalize a Serverless endpoint spec to RunPod REST API v2 (CreateEndpointRequest)."""
    out = dict(spec)
    image_name = out.pop("imageName", None)
    if not out.get("image") and image_name:
        out["image"] = str(image_name).strip()

    fb = out.get("flashboot")
    if isinstance(fb, bool):
        out["flashboot"] = "FLASHBOOT" if fb else "OFF"
    elif isinstance(fb, str):
        fb_up = fb.strip().upper()
        if fb_up in {"ON", "TRUE", "1", "FLASHBOOT"}:
            out["flashboot"] = "FLASHBOOT"
        elif fb_up == "PRIORITY_FLASHBOOT":
            out["flashboot"] = "PRIORITY_FLASHBOOT"
        else:
            out["flashboot"] = "OFF"

    if isinstance(out.get("cpu"), list):
        norm_cpus: list[dict[str, Any]] = []
        for item in out["cpu"]:
            if not isinstance(item, dict):
                continue
            cid = str(item.get("id") or item.get("cpu_type_id") or "cpu3c").strip()
            vcpu = int(item.get("vcpuCount") or item.get("vcpu_count") or 2)
            norm_cpus.append({"id": cid, "vcpuCount": max(2, vcpu)})
        if norm_cpus:
            out["cpu"] = norm_cpus

    net_vol_id = out.pop("networkVolumeId", None)
    if net_vol_id and "mounts" not in out and "networkVolumes" not in out:
        out["networkVolumes"] = [str(net_vol_id).strip()]

    image_ref = str(out.get("image") or "").strip()
    if isinstance(out.get("gpu"), dict) and _is_iviai_server_image(image_ref):
        gpu_obj = dict(out["gpu"])
        if not gpu_obj.get("minCudaVersion") and not gpu_obj.get("allowedCudaVersions"):
            gpu_obj["minCudaVersion"] = "13.0"
        out["gpu"] = gpu_obj

    reg_id = (getattr(SETTINGS, "runpod_registry_id", "") or "").strip()
    if reg_id and not out.get("registry"):
        out["registry"] = reg_id

    accel_env = _inject_pod_runtime_env(
        out.get("env") if isinstance(out.get("env"), dict) else None,
        include_pod_api_key=False,
    )
    if accel_env:
        out["env"] = accel_env

    return out


async def create_pod(spec: dict[str, Any], api_key: str | None = None) -> dict[str, Any]:
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    payload = _normalize_pod_create_spec(spec, api_key=key)
    print(
        f"[runpod] create_pod name={payload.get('name')} env_keys={sorted((payload.get('env') or {}).keys())}",
        flush=True,
    )
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=25),
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    ) as session:
        async with session.post("https://api.runpod.io/v2/pods", json=payload) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Create pod HTTP {resp.status}: {body[:240]}")
            created = json.loads(body) if body else {}
    pod_id = str(created.get("id") or "").strip() if isinstance(created, dict) else ""
    pod_key = str((payload.get("env") or {}).get("POD_API_KEY") or "").strip()
    if pod_id and pod_key:
        set_pod_token(pod_id, pod_key)
    return created


async def terminate_pod(pod_id_or_url: str, api_key: str | None = None) -> dict[str, Any]:
    pod_id = _resolve_pod_id(pod_id_or_url)
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    ) as session:
        async with session.post(
            f"https://api.runpod.io/v2/pods/{pod_id}/action",
            json={"action": "terminate"},
        ) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Terminate pod HTTP {resp.status}: {body[:240]}")
            delete_pod_token(pod_id)
            return json.loads(body) if body else {"podId": pod_id, "action": "terminate"}


async def list_runpod_registries(api_key: str | None = None) -> list[dict[str, Any]]:
    """List RunPod container registry credentials (GET /v2/registries)."""
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=15),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        async with session.get("https://api.runpod.io/v2/registries") as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Registries HTTP {resp.status}: {body[:240]}")
            data = json.loads(body) if body else {}
    items = data.get("registries") if isinstance(data, dict) else (data if isinstance(data, list) else [])
    out: list[dict[str, Any]] = []
    for item in items or []:
        if not isinstance(item, dict) or not item.get("id"):
            continue
        out.append({
            "id": str(item["id"]).strip(),
            "name": str(item.get("name") or item["id"]).strip(),
        })
    return out


_VALID_BILLING_BUCKETS = {"hour", "day", "week", "month", "year"}


def _fnum(val: Any) -> float:
    try:
        return float(val or 0.0)
    except (TypeError, ValueError):
        return 0.0


def _summarize_billing_bucket(raw: dict[str, Any]) -> dict[str, Any]:
    total = _fnum(raw.get("totalAmount"))
    gpu_cloud = _fnum(raw.get("podGpuAmount")) + _fnum(raw.get("podDiskAmount"))
    cpu_cloud = _fnum(raw.get("podCpuAmount"))
    endpoint = _fnum(raw.get("endpointAmount"))
    serverless = (
        _fnum(raw.get("serverlessGpuAmount"))
        + _fnum(raw.get("serverlessCpuAmount"))
        + _fnum(raw.get("serverlessDiskAmount"))
        + _fnum(raw.get("serverlessFeeAmount"))
    )
    storage = _fnum(raw.get("storageStandardAmount")) + _fnum(raw.get("storageHighPerformanceAmount"))
    cluster = (
        _fnum(raw.get("clusterGpuAmount"))
        + _fnum(raw.get("clusterDiskAmount"))
        + _fnum(raw.get("clusterNetworkingAmount"))
    )
    # Any residual (e.g. Global Volumes billed in totalAmount) is surfaced cleanly
    known = gpu_cloud + cpu_cloud + endpoint + serverless + storage + cluster
    global_volumes = max(0.0, round(total - known, 6)) if total > known + 0.0005 else 0.0
    return {
        "startTime": str(raw.get("startTime") or ""),
        "endTime": str(raw.get("endTime") or ""),
        "total": round(total, 4),
        "gpuCloud": round(gpu_cloud, 4),
        "cpuCloud": round(cpu_cloud, 4),
        "endpoint": round(endpoint, 4),
        "serverless": round(serverless, 4),
        "storage": round(storage, 4),
        "globalVolumes": round(global_volumes, 4),
        "cluster": round(cluster, 4),
    }


async def get_billing_history(
    start_time: str | None = None,
    end_time: str | None = None,
    bucket_size: str = "day",
    api_key: str | None = None,
) -> dict[str, Any]:
    """Fetch aggregated RunPod billing history (GET /v2/billing) defaulting to the last 30 days."""
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")

    norm_bucket = (bucket_size or "day").strip().lower()
    if norm_bucket not in _VALID_BILLING_BUCKETS:
        norm_bucket = "day"

    now_utc = dt.datetime.now(dt.timezone.utc)
    if not end_time:
        end_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    else:
        et = end_time.strip()
        end_iso = f"{et}T23:59:59Z" if len(et) == 10 else et

    if not start_time:
        start_dt = now_utc - dt.timedelta(days=30)
        start_iso = start_dt.strftime("%Y-%m-%dT00:00:00Z")
    else:
        st = start_time.strip()
        start_iso = f"{st}T00:00:00Z" if len(st) == 10 else st

    params = {
        "startTime": start_iso,
        "endTime": end_iso,
        "bucketSize": norm_bucket,
    }
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        async with session.get("https://api.runpod.io/v2/billing", params=params) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Billing HTTP {resp.status}: {body[:240]}")
            data = json.loads(body) if body else {}

    raw_records = data.get("records") if isinstance(data, dict) else []
    records = [
        _summarize_billing_bucket(r)
        for r in (raw_records if isinstance(raw_records, list) else [])
        if isinstance(r, dict)
    ]
    records.sort(key=lambda r: r.get("startTime") or "", reverse=True)

    meta = data.get("metadata") if isinstance(data, dict) and isinstance(data.get("metadata"), dict) else {}
    raw_totals = meta.get("totals") if isinstance(meta.get("totals"), dict) else None
    totals = (
        _summarize_billing_bucket(raw_totals)
        if raw_totals
        else {
            "startTime": start_iso,
            "endTime": end_iso,
            "total": round(sum(r["total"] for r in records), 4),
            "gpuCloud": round(sum(r["gpuCloud"] for r in records), 4),
            "cpuCloud": round(sum(r["cpuCloud"] for r in records), 4),
            "endpoint": round(sum(r["endpoint"] for r in records), 4),
            "serverless": round(sum(r["serverless"] for r in records), 4),
            "storage": round(sum(r["storage"] for r in records), 4),
            "globalVolumes": round(sum(r["globalVolumes"] for r in records), 4),
            "cluster": round(sum(r["cluster"] for r in records), 4),
        }
    )

    return {
        "records": records,
        "totals": totals,
        "query": {
            "startTime": start_iso,
            "endTime": end_iso,
            "bucketSize": norm_bucket,
        },
        "recordCount": len(records),
    }


async def create_serverless_endpoint(spec: dict[str, Any], api_key: str | None = None) -> dict[str, Any]:
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    payload = _normalize_serverless_create_spec(spec)
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=25),
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    ) as session:
        async with session.post("https://api.runpod.io/v2/serverless", json=payload) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Create serverless HTTP {resp.status}: {body[:240]}")
            return json.loads(body) if body else {}


async def rename_serverless_endpoint(
    endpoint_id: str,
    name: str,
    api_key: str | None = None,
) -> dict[str, Any]:
    target = (endpoint_id or "").strip().rstrip("/")
    cleaned = (name or "").strip()
    if not target or is_direct_url(target):
        raise ValueError("Serverless endpoint ID is required")
    if not cleaned:
        raise ValueError("New name is required")
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    ) as session:
        async with session.patch(
            f"https://api.runpod.io/v2/serverless/{target}",
            json={"name": cleaned},
        ) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Rename serverless HTTP {resp.status}: {body[:240]}")
            return json.loads(body) if body else {"id": target, "name": cleaned}


async def delete_serverless_endpoint(
    endpoint_id: str,
    api_key: str | None = None,
) -> dict[str, Any]:
    target = (endpoint_id or "").strip().rstrip("/")
    if not target or is_direct_url(target):
        raise ValueError("Serverless endpoint ID is required")
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        async with session.delete(f"https://api.runpod.io/v2/serverless/{target}") as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Delete serverless HTTP {resp.status}: {body[:240]}")
            return json.loads(body) if body else {"id": target, "deleted": True}


_DOCKER_TAGS_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_DOCKER_TAGS_TTL = 300.0
_CPU_TEMPLATES_CACHE: dict[str, tuple[float, list[dict[str, Any]]]] = {}
_CPU_TEMPLATES_TTL = 300.0
_HARDWARE_CACHE: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
_HARDWARE_TTL = 60.0
_DATACENTERS_CACHE: dict[str, tuple[float, list[dict[str, Any]]]] = {}
_DATACENTERS_TTL = 60.0

_STOCK_RANK = {"high": 3, "medium": 2, "low": 1, "none": 0, "unknown": 0}
_LATEST_GEN_POOLS = {
    "BLACKWELL_32",
    "BLACKWELL_96",
    "BLACKWELL_180",
    "BLACKWELL_288",
    "ADA_32_PRO",
    "ADA_48_PRO",
    "HOPPER_141",
}

_FALLBACK_CPU_FLAVORS = [
    {"id": "cpu3c", "group": "CPU3", "displayName": "CPU3 · Compute-Optimized (2 GB/vCPU · $0.030/vCPU·h)", "vcpuCount": 2, "ramGbPerVcpu": 2, "pricePerVcpu": 0.03},
    {"id": "cpu3g", "group": "CPU3", "displayName": "CPU3 · General Purpose (4 GB/vCPU · $0.040/vCPU·h)", "vcpuCount": 2, "ramGbPerVcpu": 4, "pricePerVcpu": 0.04},
    {"id": "cpu5c", "group": "CPU5", "displayName": "CPU5 · Compute-Optimized (2 GB/vCPU · $0.035/vCPU·h)", "vcpuCount": 2, "ramGbPerVcpu": 2, "pricePerVcpu": 0.035},
    {"id": "cpu5g", "group": "CPU5", "displayName": "CPU5 · General Purpose (4 GB/vCPU · $0.046/vCPU·h)", "vcpuCount": 2, "ramGbPerVcpu": 4, "pricePerVcpu": 0.046},
]

_FALLBACK_CPU_TEMPLATES = [
    {
        "id": "runpod-ubuntu-2404",
        "name": "Ubuntu 24.04 (runpod/base)",
        "image": "runpod/base:3.1.1-ubuntu2404",
        "disk": 10,
        "official": True,
    },
    {
        "id": "runpod-ubuntu-2204",
        "name": "Ubuntu 22.04 (runpod/base)",
        "image": "runpod/base:1.0.2-ubuntu2204",
        "disk": 10,
        "official": True,
    },
]


def _cpu_template_sort_key(tpl: dict[str, Any]) -> tuple[int, int, str]:
    """Rank simplest, lightest official Ubuntu base images first."""
    image = str(tpl.get("image") or "").lower()
    name = str(tpl.get("name") or "").lower()
    is_base_ubuntu = "runpod/base" in image and "ubuntu" in image
    is_ubuntu = "ubuntu" in name or "ubuntu" in image
    is_cuda = "cuda" in image or "pytorch" in image or "torch" in image
    tier = 0 if (is_base_ubuntu and not is_cuda) else (1 if (is_ubuntu and not is_cuda) else (2 if not is_cuda else 3))
    disk = int(tpl.get("disk") or 999)
    return (tier, disk, name)


async def list_runpod_cpu_templates(
    api_key: str | None = None,
    force: bool = False,
) -> list[dict[str, Any]]:
    """Fetch official lightweight CPU Pod templates from RunPod REST v2 catalog."""
    now = time.monotonic()
    cached = _CPU_TEMPLATES_CACHE.get("official_cpu")
    if not force and cached and (now - cached[0]) < _CPU_TEMPLATES_TTL:
        return cached[1]

    key = get_runpod_api_key(api_key)
    if not key:
        return list(_FALLBACK_CPU_TEMPLATES)

    templates: list[dict[str, Any]] = []
    try:
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=15),
            headers={"Authorization": f"Bearer {key}"},
        ) as session:
            async with session.get(
                "https://api.runpod.io/v2/catalog/templates",
                params={"source": "official", "category": "CPU", "products": "POD", "limit": 50},
            ) as resp:
                if resp.ok:
                    data = await resp.json(content_type=None)
                    raw_list = data.get("templates") if isinstance(data, dict) else (data if isinstance(data, list) else [])
                    for item in raw_list or []:
                        if not isinstance(item, dict):
                            continue
                        if item.get("serverless"):
                            continue
                        image = str(item.get("image") or "").strip()
                        if not image:
                            continue
                        templates.append({
                            "id": str(item.get("id") or image),
                            "name": str(item.get("name") or image),
                            "image": image,
                            "disk": int(item.get("disk") or 10),
                            "official": bool(item.get("official", True)),
                        })
    except Exception:
        templates = []

    if not templates:
        templates = list(_FALLBACK_CPU_TEMPLATES)
    else:
        templates.sort(key=_cpu_template_sort_key)

    _CPU_TEMPLATES_CACHE["official_cpu"] = (now, templates)
    return templates


def _semver_sort_key(tag_name: str) -> tuple[int, ...]:
    nums = re.findall(r"\d+", tag_name)
    return tuple(int(n) for n in nums) if nums else (0,)


async def list_forgehub_docker_tags(
    repository: str = "marcoscmonteiro/iviai-server",
    prefix: str = "",
    force: bool = False,
) -> dict[str, Any]:
    """List Docker Hub tags for marcoscmonteiro/iviai-server (optionally filtered by prefix)."""
    cache_key = f"{repository}:{prefix}"
    now = time.monotonic()
    cached = _DOCKER_TAGS_CACHE.get(cache_key)
    if not force and cached and (now - cached[0]) < _DOCKER_TAGS_TTL:
        return cached[1]

    url = f"https://hub.docker.com/v2/repositories/{repository}/tags?page_size=100"
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
        async with session.get(url) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"Docker Hub HTTP {resp.status}: {body[:200]}")
            data = json.loads(body) if body else {}

    results = data.get("results") if isinstance(data, dict) else []
    tags: list[dict[str, Any]] = []
    if isinstance(results, list):
        for item in results:
            if not isinstance(item, dict):
                continue
            name = str(item.get("name") or "").strip()
            if not name or (prefix and not name.startswith(prefix)):
                continue
            tags.append({
                "tag": name,
                "image": f"{repository}:{name}",
                "lastUpdated": item.get("last_updated") or "",
                "sizeBytes": item.get("full_size"),
            })

    tags.sort(key=lambda t: (_semver_sort_key(t["tag"]), t.get("lastUpdated") or ""), reverse=True)
    payload = {"repository": repository, "prefix": prefix, "tags": tags}
    _DOCKER_TAGS_CACHE[cache_key] = (now, payload)
    return payload


def _normalize_stock_status(raw: Any) -> str:
    s = str(raw or "").strip().lower()
    if s == "high":
        return "High"
    if s == "medium":
        return "Medium"
    if s == "low":
        return "Low"
    if s in {"none", "unavailable", "out_of_stock", "0", ""}:
        return "None"
    return s.capitalize()


def _is_stock_available(stock_status: str) -> bool:
    return stock_status.lower() in {"high", "medium", "low"}


async def _fetch_catalog_gpus_raw(
    session: aiohttp.ClientSession,
    product: str,
) -> list[dict[str, Any]]:
    params = {"include": "AVAILABILITY", "product": product.upper()}
    async with session.get("https://api.runpod.io/v2/catalog/gpus", params=params) as resp:
        if not resp.ok:
            raise RuntimeError(f"Catalog GPUs HTTP {resp.status}")
        data = await resp.json(content_type=None)
    items = data if isinstance(data, list) else (
        data.get("gpus") or data.get("data") or []
        if isinstance(data, dict) else []
    )
    return [x for x in items if isinstance(x, dict)]


def _parse_catalog_gpus(
    raw_items: list[dict[str, Any]],
    product: str,
    datacenter_id: str,
) -> list[dict[str, Any]]:
    gpus: list[dict[str, Any]] = []
    dc_upper = datacenter_id.strip().upper()
    is_serverless = product.strip().lower() == "serverless"
    for item in raw_items:
        gid = str(item.get("id") or item.get("gpuTypeId") or "").strip()
        if not gid:
            continue
        dc_list = item.get("dataCenters") if isinstance(item.get("dataCenters"), list) else []
        if dc_upper:
            matched_dc = next(
                (
                    a for a in dc_list
                    if isinstance(a, dict)
                    and str(a.get("id") or a.get("dataCenterId") or "").strip().upper() == dc_upper
                ),
                None,
            )
            stock = _normalize_stock_status(matched_dc.get("availability") if matched_dc else "NONE")
        else:
            stock = _normalize_stock_status(item.get("availability"))

        price_obj = item.get("price") if isinstance(item.get("price"), dict) else {}
        if is_serverless:
            price = price_obj.get("serverless") or price_obj.get("secure")
        else:
            price = price_obj.get("secure") or price_obj.get("community")

        mem = item.get("memory") if item.get("memory") is not None else item.get("memoryInGb")
        gpus.append({
            "id": gid,
            "displayName": str(item.get("name") or item.get("displayName") or gid),
            "memoryInGb": int(mem) if isinstance(mem, (int, float)) else None,
            "pricePerHr": float(price) if isinstance(price, (int, float)) and price > 0 else None,
            "stockStatus": stock,
            "available": _is_stock_available(stock),
            "poolId": item.get("pool") or item.get("poolId"),
        })
    return gpus


def _build_serverless_pools(gpus: list[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for g in gpus:
        pid = g.get("poolId")
        if not pid:
            continue
        grouped.setdefault(str(pid), []).append(g)

    pools: list[dict[str, Any]] = []
    for pid, members in grouped.items():
        best_stock = max(
            (m.get("stockStatus") or "None" for m in members),
            key=lambda s: _STOCK_RANK.get(s.lower(), 0),
        )
        mems = [m["memoryInGb"] for m in members if isinstance(m.get("memoryInGb"), (int, float))]
        prices = [m["pricePerHr"] for m in members if isinstance(m.get("pricePerHr"), (int, float))]
        max_mem = max(mems) if mems else None
        price = min(prices) if prices else None
        names = [m["displayName"] for m in members]
        is_pro = "PRO" in pid or pid.startswith(("BLACKWELL_", "HOPPER_"))
        gen = "latest" if pid in _LATEST_GEN_POOLS else "previous"
        label = f"{max_mem} GB" if max_mem else pid
        if is_pro:
            label += " PRO"
        pools.append({
            "id": pid,
            "poolId": pid,
            "displayName": label,
            "gpuNames": names,
            "gpuCount": len(members),
            "memoryInGb": max_mem,
            "pricePerHr": price,
            "stockStatus": best_stock,
            "available": _is_stock_available(best_stock),
            "generation": gen,
            "pro": is_pro,
        })
    pools.sort(key=lambda p: (p.get("memoryInGb") or 9999, p.get("pricePerHr") or 9999, p["id"]))
    return pools


async def _fetch_catalog_cpus_raw(
    session: aiohttp.ClientSession,
    product: str,
) -> list[dict[str, Any]]:
    params = {"include": "AVAILABILITY", "product": product.upper()}
    async with session.get("https://api.runpod.io/v2/catalog/cpus", params=params) as resp:
        if resp.status in (400, 422):
            async with session.get("https://api.runpod.io/v2/catalog/cpus") as fallback_resp:
                if not fallback_resp.ok:
                    raise RuntimeError(f"Catalog CPUs HTTP {fallback_resp.status}")
                data = await fallback_resp.json(content_type=None)
        elif not resp.ok:
            raise RuntimeError(f"Catalog CPUs HTTP {resp.status}")
        else:
            data = await resp.json(content_type=None)

    items = data if isinstance(data, list) else (
        data.get("cpus") or data.get("data") or []
        if isinstance(data, dict) else []
    )
    return [x for x in items if isinstance(x, dict)]


def _parse_catalog_cpus(
    raw_items: list[dict[str, Any]],
    product: str,
    datacenter_id: str = "",
) -> list[dict[str, Any]]:
    is_serverless = product.strip().lower() == "serverless"
    dc_upper = datacenter_id.strip().upper()
    cpus: list[dict[str, Any]] = []
    for item in raw_items:
        cid = str(item.get("id") or "").strip()
        if not cid:
            continue
        group = str(item.get("group") or "").strip()
        name = str(item.get("name") or cid).strip()
        ram_per_vcpu = item.get("ramGbPerVcpu")
        price_obj = item.get("price") if isinstance(item.get("price"), dict) else {}
        price_per_vcpu = price_obj.get("serverlessPerVcpu") if is_serverless else price_obj.get("securePerVcpu")
        if is_serverless and (not price_per_vcpu or float(price_per_vcpu) <= 0):
            continue
        vcpu_obj = item.get("vcpu") if isinstance(item.get("vcpu"), dict) else {}
        min_vcpu = int(vcpu_obj.get("min") or 2)

        has_dc_field = "dataCenters" in item and isinstance(item.get("dataCenters"), list)
        dc_list = item.get("dataCenters") if has_dc_field else []
        if dc_upper:
            if has_dc_field:
                matched_dc = next(
                    (
                        a for a in dc_list
                        if isinstance(a, dict)
                        and str(a.get("id") or a.get("dataCenterId") or "").strip().upper() == dc_upper
                    ),
                    None,
                )
                raw_stock = (
                    matched_dc.get("availability") or matched_dc.get("stockStatus")
                    if matched_dc
                    else "NONE"
                )
                stock = _normalize_stock_status(raw_stock)
            else:
                stock = _normalize_stock_status(item.get("availability") or "HIGH")
        else:
            if item.get("availability"):
                stock = _normalize_stock_status(item.get("availability"))
            elif dc_list:
                best = "None"
                best_rank = 0
                for a in dc_list:
                    if not isinstance(a, dict):
                        continue
                    st = _normalize_stock_status(a.get("availability") or a.get("stockStatus"))
                    rk = _STOCK_RANK.get(st.lower(), 0)
                    if rk > best_rank:
                        best_rank = rk
                        best = st
                stock = best
            else:
                stock = "High"

        parts = [f"{group} · {name}" if group else name]
        meta: list[str] = []
        if ram_per_vcpu:
            meta.append(f"{ram_per_vcpu} GB/vCPU")
        if isinstance(price_per_vcpu, (int, float)) and price_per_vcpu > 0:
            meta.append(f"${float(price_per_vcpu):.3f}/vCPU·h")
        if meta:
            parts.append(f"({' · '.join(meta)})")
        cpus.append({
            "id": cid,
            "group": group,
            "displayName": " ".join(parts),
            "vcpuCount": min_vcpu,
            "ramGbPerVcpu": ram_per_vcpu,
            "pricePerVcpu": float(price_per_vcpu) if isinstance(price_per_vcpu, (int, float)) else None,
            "pricePerHr": round(float(price_per_vcpu) * min_vcpu, 4) if isinstance(price_per_vcpu, (int, float)) else None,
            "stockStatus": stock,
            "available": _is_stock_available(stock),
        })
    return cpus


async def _fetch_catalog_cpus_rest(
    session: aiohttp.ClientSession,
    product: str,
    datacenter_id: str = "",
) -> list[dict[str, Any]]:
    raw = await _fetch_catalog_cpus_raw(session, product)
    return _parse_catalog_cpus(raw, product, datacenter_id)


async def list_runpod_hardware(
    product: str = "pod",
    datacenter_id: str = "",
    api_key: str | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """Fetch available GPUs/CPUs (filtered by datacenter when provided) from RunPod REST v2 API."""
    norm_product = "serverless" if product.strip().lower() == "serverless" else "pod"
    norm_dc = datacenter_id.strip().upper()
    cache_key = (norm_product, norm_dc)
    now = time.monotonic()
    cached = _HARDWARE_CACHE.get(cache_key)
    if not force and cached and (now - cached[0]) < _HARDWARE_TTL:
        return cached[1]

    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")

    warnings: list[str] = []
    gpus: list[dict[str, Any]] = []
    cpus: list[dict[str, Any]] = []

    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        gpu_res, cpu_res = await asyncio.gather(
            _fetch_catalog_gpus_raw(session, norm_product),
            _fetch_catalog_cpus_raw(session, norm_product),
            return_exceptions=True,
        )
        if isinstance(gpu_res, BaseException):
            warnings.append(str(gpu_res))
        else:
            gpus = _parse_catalog_gpus(gpu_res, norm_product, norm_dc)
        if isinstance(cpu_res, BaseException):
            warnings.append(str(cpu_res))
        else:
            cpus = _parse_catalog_cpus(cpu_res, norm_product, norm_dc)

    serverless_pools = _build_serverless_pools(gpus) if norm_product == "serverless" else []

    if not cpus:
        cpus = [
            {**cpu, "pricePerHr": round((cpu.get("pricePerVcpu") or 0.03) * 2, 4), "stockStatus": "High", "available": True}
            for cpu in _FALLBACK_CPU_FLAVORS
        ]

    cpus.sort(
        key=lambda c: (
            -_STOCK_RANK.get(str(c.get("stockStatus") or "").lower(), 0),
            c.get("pricePerHr") if c.get("pricePerHr") is not None else 9999.0,
            c.get("displayName") or "",
        )
    )

    gpus.sort(
        key=lambda g: (
            -_STOCK_RANK.get(str(g.get("stockStatus") or "").lower(), 0),
            g.get("pricePerHr") if g.get("pricePerHr") is not None else 9999.0,
            g.get("displayName") or "",
        )
    )
    payload = {
        "product": norm_product,
        "datacenterId": norm_dc,
        "gpus": gpus,
        "cpus": cpus,
        "serverlessPools": serverless_pools,
        "warnings": warnings,
    }
    _HARDWARE_CACHE[cache_key] = (now, payload)
    return payload


async def list_runpod_datacenters(
    api_key: str | None = None,
    force: bool = False,
) -> list[dict[str, Any]]:
    """Fetch all RunPod datacenters enriched with S3 support and live GPU availability."""
    now = time.monotonic()
    cached = _DATACENTERS_CACHE.get("all")
    if not force and cached and (now - cached[0]) < _DATACENTERS_TTL:
        return cached[1]

    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")

    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=20),
        headers={"Authorization": f"Bearer {key}"},
    ) as session:
        async def _get_dcs():
            async with session.get("https://api.runpod.io/v2/catalog/datacenters") as resp:
                if not resp.ok:
                    raise RuntimeError(f"Catalog datacenters HTTP {resp.status}")
                data = await resp.json(content_type=None)
                return data.get("dataCenters") if isinstance(data, dict) else (data if isinstance(data, list) else [])

        dcs_raw, gpus_raw, cpus_raw = await asyncio.gather(
            _get_dcs(),
            _fetch_catalog_gpus_raw(session, "POD"),
            _fetch_catalog_cpus_raw(session, "POD"),
            return_exceptions=True,
        )
        if isinstance(dcs_raw, BaseException):
            raise RuntimeError(str(dcs_raw))
        gpu_items = [] if isinstance(gpus_raw, BaseException) else gpus_raw
        cpu_items = [] if isinstance(cpus_raw, BaseException) else cpus_raw

    out: list[dict[str, Any]] = []
    for dc in dcs_raw:
        if not isinstance(dc, dict) or not dc.get("id"):
            continue
        dc_id = str(dc["id"]).strip().upper()
        gpu_avail = _parse_catalog_gpus(gpu_items, "pod", dc_id) if gpu_items else []
        gpu_avail.sort(
            key=lambda g: (
                -_STOCK_RANK.get(str(g.get("stockStatus") or "").lower(), 0),
                g.get("pricePerHr") if g.get("pricePerHr") is not None else 9999.0,
                g.get("displayName") or "",
            )
        )
        cpu_avail = _parse_catalog_cpus(cpu_items, "pod", dc_id) if cpu_items else []
        cpu_avail.sort(
            key=lambda c: (
                -_STOCK_RANK.get(str(c.get("stockStatus") or "").lower(), 0),
                c.get("pricePerHr") if c.get("pricePerHr") is not None else 9999.0,
                c.get("displayName") or "",
            )
        )
        has_cpu = any(bool(c.get("available")) for c in cpu_avail) if cpu_avail else True
        out.append({
            "id": dc_id,
            "name": str(dc.get("name") or dc_id),
            "region": str(dc.get("region") or ""),
            "globalNetwork": bool(dc.get("globalNetwork")),
            "s3Supported": is_runpod_s3_datacenter(dc_id),
            "networkVolumeTypes": dc.get("networkVolumeTypes") or [],
            "networkVolumePrice": dc.get("networkVolumePrice") or {},
            "gpuAvailability": gpu_avail,
            "cpuAvailability": cpu_avail,
            "hasCpu": has_cpu,
        })

    out.sort(key=lambda d: (d.get("region") or "ZZZ", d["id"]))
    _DATACENTERS_CACHE["all"] = (now, out)
    return out


_POPULATE_TASKS: dict[str, dict[str, Any]] = {}
_POPULATE_BG: dict[str, asyncio.Task[Any]] = {}
_POPULATE_LOADED = False


def _populate_tasks_file() -> Path:
    return SETTINGS.storage_dir / "populate_tasks.json"


def _save_populate_tasks() -> None:
    try:
        path = _populate_tasks_file()
        path.parent.mkdir(parents=True, exist_ok=True)
        items = sorted(
            _POPULATE_TASKS.values(),
            key=lambda x: str(x.get("startedAt") or ""),
            reverse=True,
        )[:20]
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(items, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(path)
    except Exception:
        pass


def _load_populate_tasks() -> None:
    global _POPULATE_LOADED
    if _POPULATE_LOADED:
        return
    _POPULATE_LOADED = True
    try:
        path = _populate_tasks_file()
        if not path.is_file():
            return
        raw = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, list):
            return
        for item in raw:
            if isinstance(item, dict) and item.get("podId"):
                pid = str(item["podId"])
                _POPULATE_TASKS.setdefault(pid, item)
    except Exception:
        pass


_IVIAI_SERVER_RAW_BASE = "https://raw.githubusercontent.com/iviai-studio/iviai-server/main"


def _is_iviai_server_image(image: str) -> bool:
    low = (image or "").strip().lower()
    return "iviai-server" in low or "runpod-forgehub" in low


def _build_generic_populate_script(
    profiles_csv: str,
    maintenance_opts: dict[str, Any] | None,
    auto_terminate: bool = True,
) -> str:
    """Build a self-contained bash command running update-models.sh on any Ubuntu CPU image."""
    raw_profiles = [p.strip() for p in (profiles_csv or "core").split(",") if p.strip()]
    expanded: list[str] = []
    for p in raw_profiles:
        if p == "qwen-all":
            expanded.extend(["qwen21", "krea2", "pimpmypony"])
        elif p not in expanded:
            expanded.append(p)
    if not expanded:
        expanded = ["core"]

    flags: list[str] = [f'--profiles "{",".join(expanded)}"']
    if maintenance_opts:
        if maintenance_opts.get("missing_only"):
            flags.append("--missing-only")
        if maintenance_opts.get("dry_run"):
            flags.append("--dry-run")
        if maintenance_opts.get("prune_models"):
            flags.append("--prune-models")
        if maintenance_opts.get("clean_cache"):
            flags.append("--clean-cache")
    else:
        flags.append("--missing-only")
    flags_str = " ".join(flags)

    self_term_cmd = ""
    if auto_terminate:
        self_term_cmd = (
            "sleep 8; "
            'if [ -n "${RUNPOD_POD_ID:-}" ]; then '
            'if command -v runpodctl >/dev/null 2>&1; then '
            'runpodctl remove pod "$RUNPOD_POD_ID" >/dev/null 2>&1 || runpodctl pod delete "$RUNPOD_POD_ID" >/dev/null 2>&1 || true; '
            "fi; "
            'if [ -n "${RUNPOD_API_KEY:-}" ]; then '
            'curl -fsS -X POST "https://api.runpod.io/v2/pods/${RUNPOD_POD_ID}/action" '
            '-H "Authorization: Bearer ${RUNPOD_API_KEY}" -H "Content-Type: application/json" '
            '-d \'{"action":"terminate"}\' >/dev/null 2>&1 || '
            'curl -fsS -X DELETE "https://api.runpod.io/v2/pods/${RUNPOD_POD_ID}" '
            '-H "Authorization: Bearer ${RUNPOD_API_KEY}" >/dev/null 2>&1 || true; '
            "fi; "
            "fi; "
        )

    return (
        "set -uo pipefail; "
        "export DEBIAN_FRONTEND=noninteractive; "
        "if ! command -v curl >/dev/null 2>&1; then "
        "apt-get update -qq && apt-get install -y -qq --no-install-recommends curl ca-certificates >/dev/null; "
        "fi; "
        '_gh_get() { if [ -n "${GITHUB_TOKEN:-}" ]; then curl -fsSL -H "Authorization: Bearer $GITHUB_TOKEN" "$1" -o "$2"; else curl -fsSL "$1" -o "$2"; fi; }; '
        "mkdir -p /tmp/iviai-pop; "
        f'_gh_get "{_IVIAI_SERVER_RAW_BASE}/update-models.sh" "/tmp/iviai-pop/update-models.sh"; '
        'chmod +x "/tmp/iviai-pop/update-models.sh"; '
        'export VOL_ROOT="${VOL_ROOT:-/workspace}"; '
        f'if "/tmp/iviai-pop/update-models.sh" {flags_str}; then '
        'echo "IVIAI_POPULATE_DONE:ok"; _rc=0; '
        "else "
        'echo "IVIAI_POPULATE_DONE:error"; _rc=1; '
        "fi; "
        f"{self_term_cmd}"
        "exit $_rc"
    )


async def _fetch_pod_status_v2(pod_id: str, api_key: str) -> str:
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=10),
        headers={"Authorization": f"Bearer {api_key}"},
    ) as session:
        async with session.get(f"https://api.runpod.io/v2/pods/{pod_id}") as resp:
            if not resp.ok:
                return ""
            data = await resp.json(content_type=None)
            if isinstance(data, dict):
                return str(data.get("desiredStatus") or data.get("status") or "").upper()
    return ""


_ARIA2_PROG_RE = re.compile(
    r"\((\d{1,3})%\).*?DL:([^\s\]]+)(?:.*?ETA:([^\s\]]+))?"
)
_STEP_RE = re.compile(r"\[(\d+)/(\d+)\]\s+(MISSING|RESUMING|OK|UPDATE|WARN)\s+(.+)")
_LEGACY_POPULATE_RE = re.compile(
    r"populate:\s*\[(\d+)/(\d+)\]\s*(downloading|skipping|cached|exists|ok|failed)\s+([^\s]+)",
    re.IGNORECASE,
)
_FILE_TMP_RE = re.compile(r"FILE:\s+\S*/models/(.+?)(?:\.tmp)?\s*$")
_TS_PREFIX_RE = re.compile(r"^\[\d{4}-\d{2}-\d{2}T[\d:.]+Z\]\s*")
_NOISY_LOG_SUBSTRS = (
    "Download Results:",
    "Download Progress Summary",
    "gid   |stat|avg speed",
    "Status Legend:",
    "(OK):download completed",
    "------+----+-----------",
    "================",
    "----------------",
)


def _parse_populate_logs(lines: list[str], prev_prep: dict[str, Any] | None = None) -> dict[str, Any]:
    """Parse update-models.sh [IVIAI_EVENT] + fallback text + aria2c progress lines into structured telemetry."""
    prev = prev_prep if isinstance(prev_prep, dict) else {}
    total = int(prev.get("total") or 0)
    downloaded = int(prev.get("downloaded") or 0)
    skipped = int(prev.get("skipped") or 0)
    failed = int(prev.get("failed") or 0)
    failed_models: list[str] = list(prev.get("failed_models") or [])
    seen_failed: set[str] = set(failed_models)
    current_file: str | None = prev.get("current_file")
    resuming = bool(prev.get("resuming"))
    file_pct: int | None = prev.get("file_pct")
    speed: str | None = prev.get("speed")
    eta: str | None = prev.get("eta")
    saw_events = False
    fallback_dl = 0
    fallback_skip = 0
    fallback_max_done = 0
    clean_logs: list[str] = []

    for raw_line in lines:
        line = str(raw_line or "").strip()
        if not line or line.startswith(("id:", "event:", "retry:")):
            continue
        body = _TS_PREFIX_RE.sub("", line).strip()
        if not body:
            continue

        if "[IVIAI_EVENT]" in body:
            saw_events = True
            json_part = body.split("[IVIAI_EVENT]", 1)[1].strip()
            try:
                ev = json.loads(json_part)
            except Exception:
                continue
            if not isinstance(ev, dict):
                continue
            kind = str(ev.get("event") or "")
            if isinstance(ev.get("total"), int) and ev["total"] > 0:
                total = ev["total"]
            if isinstance(ev.get("downloaded"), int):
                downloaded = max(downloaded, ev["downloaded"])
            if isinstance(ev.get("skipped"), int):
                skipped = max(skipped, ev["skipped"])
            if isinstance(ev.get("failed"), int):
                failed = max(failed, ev["failed"])
            if kind == "downloading":
                current_file = str(ev.get("file") or "") or None
                resuming = bool(ev.get("resuming"))
                file_pct = None
                speed = None
                eta = None
            elif kind == "progress":
                current_file = None
                resuming = False
                file_pct = None
                speed = None
                eta = None
            elif kind == "fail":
                fname = str(ev.get("file") or "unknown")
                reason = str(ev.get("reason") or "Falha no download")
                entry = f"{fname} — {reason}"
                if entry not in seen_failed:
                    seen_failed.add(entry)
                    failed_models.append(entry)
                current_file = None
                resuming = False
                file_pct = None
                speed = None
                eta = None
            continue

        # In-file aria2c progress line
        m_aria = _ARIA2_PROG_RE.search(body)
        if m_aria:
            file_pct = min(100, max(0, int(m_aria.group(1))))
            speed = m_aria.group(2)
            eta = m_aria.group(3)
            continue

        # Fallback: FILE: /runpod-volume/models/<rel>.tmp
        m_file = _FILE_TMP_RE.search(body)
        if m_file:
            current_file = m_file.group(1).strip()
            continue

        # Fallback step parsing (works with both old and new update-models.sh)
        m_step = _STEP_RE.search(body)
        if m_step:
            idx = int(m_step.group(1))
            tot = int(m_step.group(2))
            verb = m_step.group(3)
            rel_txt = m_step.group(4).split(" (", 1)[0].split(" — ", 1)[0].strip()
            if tot > 0:
                total = max(total, tot)
            if not saw_events:
                if verb in {"OK", "WARN"}:
                    fallback_skip += 1
                    fallback_max_done = max(fallback_max_done, idx)
                    current_file = None
                    file_pct = None
                elif verb in {"MISSING", "RESUMING", "UPDATE"}:
                    fallback_max_done = max(fallback_max_done, max(0, idx - 1))
                    current_file = rel_txt or current_file
                    resuming = verb == "RESUMING"
                    file_pct = None
                    speed = None
                    eta = None

        m_leg = _LEGACY_POPULATE_RE.search(body)
        if m_leg:
            idx = int(m_leg.group(1))
            tot = int(m_leg.group(2))
            verb = m_leg.group(3).lower()
            fname = m_leg.group(4).strip()
            if tot > 0:
                total = max(total, tot)
            if not saw_events:
                if verb == "downloading":
                    fallback_dl = max(fallback_dl, max(0, idx - 1))
                    current_file = fname
                    resuming = False
                    file_pct = None
                    speed = None
                    eta = None
                elif verb in {"skipping", "cached", "exists", "ok"}:
                    fallback_max_done = max(fallback_max_done, idx)
                    current_file = None
                elif verb == "failed":
                    entry = f"{fname} — Falha no download"
                    if entry not in seen_failed:
                        seen_failed.add(entry)
                        failed_models.append(entry)
                    failed = max(failed, len(failed_models))

        if not saw_events and "populate: done" in body.lower():
            if total > 0 and failed == 0:
                fallback_dl = max(fallback_dl, max(0, total - fallback_skip))
            current_file = None
            resuming = False
            file_pct = None
            speed = None
            eta = None

        if not saw_events and body.startswith("DONE:"):
            fallback_dl += 1
            current_file = None
            file_pct = None
            speed = None
            eta = None

        if "FAILED:" in body:
            after = body.split("FAILED:", 1)[1].strip()
            if after and not any(after.split(" ")[0] in f for f in failed_models):
                failed_models.append(after)
                if failed < len(failed_models):
                    failed = len(failed_models)

        if any(noise in body for noise in _NOISY_LOG_SUBSTRS):
            continue
        if body.startswith("IVIAI_POPULATE_DONE:"):
            continue
        clean_logs.append(body)

    if not saw_events:
        downloaded = max(downloaded, fallback_dl)
        inferred_skip = max(fallback_skip, max(0, fallback_max_done - downloaded - failed))
        skipped = max(skipped, inferred_skip)

    done = downloaded + skipped
    overall_pct = 0
    if total > 0:
        frac = done + ((file_pct / 100.0) if (current_file and file_pct is not None) else 0.0)
        overall_pct = min(100, max(0, int(round((frac / total) * 100))))

    prep: dict[str, Any] | None = None
    if total > 0 or failed > 0 or current_file:
        prep = {
            "total": total,
            "downloaded": downloaded,
            "skipped": skipped,
            "failed": failed,
            "failed_models": failed_models,
            "current_file": current_file,
            "resuming": resuming,
            "file_pct": file_pct,
            "speed": speed,
            "eta": eta,
            "overall_pct": overall_pct,
        }

    error_summary: str | None = None
    if failed_models:
        head = failed_models[0]
        extra = f" (+{len(failed_models) - 1} outra(s))" if len(failed_models) > 1 else ""
        error_summary = f"{len(failed_models)} falha(s): {head}{extra}"
    elif failed > 0:
        error_summary = f"{failed} falha(s) durante o download dos modelos."

    return {
        "prep": prep,
        "error": error_summary,
        "clean_logs": clean_logs[-40:],
    }


async def _monitor_populate_task(
    pod_id: str,
    api_key: str | None,
    auto_terminate: bool,
    maintenance_opts: dict[str, Any] | None = None,
    is_generic_cpu: bool = False,
) -> None:
    pod_url = f"https://{pod_id}-8000.proxy.runpod.net"
    task_info = _POPULATE_TASKS[pod_id]
    deadline = time.monotonic() + 6 * 3600
    use_update_script = bool(maintenance_opts)
    triggered_update = False
    key = get_runpod_api_key(api_key)
    try:
        while time.monotonic() < deadline:
            await asyncio.sleep(5)
            try:
                if is_generic_cpu:
                    if not key:
                        continue
                    v2_lines = await _fetch_v2_log_snapshot(
                        f"https://api.runpod.io/v2/pods/{pod_id}/logs",
                        key,
                        tail=200,
                    )
                    parsed = _parse_populate_logs(
                        v2_lines,
                        prev_prep=task_info.get("prep") if isinstance(task_info.get("prep"), dict) else None,
                    )
                    if parsed["clean_logs"]:
                        task_info["logs"] = parsed["clean_logs"]
                    elif v2_lines:
                        task_info["logs"] = v2_lines[-15:]
                    if parsed["prep"]:
                        task_info["prep"] = parsed["prep"]
                    if parsed["error"]:
                        task_info["error"] = parsed["error"]
                    if v2_lines and task_info["phase"] == "booting":
                        task_info["phase"] = "populating"
                    task_info["updatedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
                    joined = "\n".join(v2_lines)
                    done_status: str | None = None
                    if "IVIAI_POPULATE_DONE:ok" in joined:
                        done_status = "completed"
                    elif "IVIAI_POPULATE_DONE:error" in joined:
                        prep_obj = task_info.get("prep") if isinstance(task_info.get("prep"), dict) else {}
                        done_cnt = int(prep_obj.get("downloaded") or 0) + int(prep_obj.get("skipped") or 0)
                        done_status = "partial" if done_cnt > 0 else "failed"
                        if not task_info.get("error"):
                            task_info["error"] = "Falha na carga dos modelos (verifique os logs)."
                    else:
                        pod_st = await _fetch_pod_status_v2(pod_id, key)
                        if pod_st in {"EXITED", "TERMINATED"}:
                            if "update-models.sh finished (rc=0)" in joined:
                                done_status = "completed"
                            else:
                                prep_obj = task_info.get("prep") if isinstance(task_info.get("prep"), dict) else {}
                                done_cnt = int(prep_obj.get("downloaded") or 0) + int(prep_obj.get("skipped") or 0)
                                done_status = "partial" if done_cnt > 0 else "failed"
                                if not task_info.get("error"):
                                    task_info["error"] = "Pod encerrou com erro durante a carga (verifique os logs)."
                    if done_status:
                        if done_status == "completed":
                            vol_id_done = str(task_info.get("networkVolumeId") or "").strip()
                            prof_list = [p.strip() for p in str(task_info.get("profiles") or "").split(",") if p.strip()]
                            if vol_id_done and prof_list:
                                pruned = bool(maintenance_opts and maintenance_opts.get("prune_models"))
                                merged_profs = record_volume_profiles(vol_id_done, prof_list, replace=pruned)
                                await sync_volume_profile_tags(vol_id_done, merged_profs, api_key=api_key)
                        if auto_terminate:
                            task_info["phase"] = "terminating"
                            _save_populate_tasks()
                            try:
                                await terminate_pod(pod_id, api_key)
                                task_info["terminated"] = True
                            except Exception as exc:
                                err_low = str(exc).lower()
                                if "404" in err_low or "not found" in err_low:
                                    task_info["terminated"] = True
                                else:
                                    prev_err = task_info.get("error")
                                    term_err = f"Auto-terminate failed: {exc}"
                                    task_info["error"] = f"{prev_err} | {term_err}" if prev_err else term_err
                        task_info["phase"] = done_status
                        _save_populate_tasks()
                        return
                    continue

                if use_update_script and not triggered_update:
                    await get_pod_maintenance_status(pod_url, api_key=api_key)
                    await trigger_pod_model_update(pod_url, maintenance_opts or {}, api_key=api_key)
                    triggered_update = True
                    task_info["phase"] = "populating"
                    task_info["updatedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
                    continue

                if use_update_script and triggered_update:
                    st_res = await get_pod_maintenance_status(pod_url, api_key=api_key)
                    log_res = await get_pod_logs(pod_url, tail=30, api_key=api_key)
                    lines = log_res.get("lines") if isinstance(log_res.get("lines"), list) else []
                    task_info["logs"] = lines[-15:]
                    task_info["updatedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
                    running = bool(st_res.get("running"))
                    status_str = str(st_res.get("status") or "").lower()
                    if not running and status_str in {"ok", "done", "completed", "failed", "error"}:
                        if status_str in {"ok", "done", "completed"}:
                            vol_id_done = str(task_info.get("networkVolumeId") or "").strip()
                            prof_list = [p.strip() for p in str(task_info.get("profiles") or "").split(",") if p.strip()]
                            if vol_id_done and prof_list:
                                pruned = bool(maintenance_opts and maintenance_opts.get("prune_models"))
                                merged_profs = record_volume_profiles(vol_id_done, prof_list, replace=pruned)
                                await sync_volume_profile_tags(vol_id_done, merged_profs, api_key=api_key)
                        if auto_terminate:
                            task_info["phase"] = "terminating"
                            try:
                                await terminate_pod(pod_id, api_key)
                                task_info["terminated"] = True
                            except Exception as exc:
                                task_info["error"] = f"Auto-terminate failed: {exc}"
                        task_info["phase"] = "completed" if status_str in {"ok", "done", "completed"} else "failed"
                        if st_res.get("error"):
                            task_info["error"] = str(st_res["error"])
                        return
                    continue

                v2_lines: list[str] = []
                if key:
                    try:
                        v2_lines = await _fetch_v2_log_snapshot(
                            f"https://api.runpod.io/v2/pods/{pod_id}/logs",
                            key,
                            tail=200,
                        )
                    except Exception:
                        v2_lines = []
                if v2_lines:
                    parsed = _parse_populate_logs(
                        v2_lines,
                        prev_prep=task_info.get("prep") if isinstance(task_info.get("prep"), dict) else None,
                    )
                    if parsed["clean_logs"]:
                        task_info["logs"] = parsed["clean_logs"]
                    else:
                        task_info["logs"] = v2_lines[-15:]
                    if parsed["prep"]:
                        task_info["prep"] = parsed["prep"]
                    if parsed["error"]:
                        task_info["error"] = parsed["error"]
                    joined_v2 = "\n".join(v2_lines)
                    if task_info["phase"] == "booting" and (
                        parsed["prep"]
                        or "populate:" in joined_v2
                        or "[IVIAI_EVENT]" in joined_v2
                    ):
                        task_info["phase"] = "populating"
                else:
                    joined_v2 = ""

                prep_file: dict[str, Any] | None = None
                try:
                    res = await get_pod_logs(pod_url, tail=30, api_key=api_key)
                    lines = res.get("lines") if isinstance(res.get("lines"), list) else []
                    if lines and not v2_lines:
                        task_info["logs"] = lines[-15:]
                    if isinstance(res.get("prep"), dict):
                        prep_file = res.get("prep")
                except Exception:
                    pass

                health: dict[str, Any] = {}
                try:
                    health = await get_serverless_platform_health(pod_url, api_key=api_key, force=True)
                except Exception:
                    health = {}

                task_info["updatedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
                st = str((prep_file or {}).get("status") or "").lower()
                if st in {"running", "downloading"} and task_info["phase"] == "booting":
                    task_info["phase"] = "populating"

                is_ready = (
                    st in {"ok", "skipped"}
                    or str(health.get("comfyui") or "").lower() == "ready"
                    or "IVIAI_POPULATE_DONE:ok" in joined_v2
                    or "update-models.sh finished (rc=0)" in joined_v2
                    or "populate: done" in joined_v2.lower()
                )
                if is_ready:
                    if isinstance(task_info.get("prep"), dict) and (task_info["prep"].get("total") or 0) > 0:
                        tot = int(task_info["prep"]["total"])
                        skip = int(task_info["prep"].get("skipped") or 0)
                        fail_cnt = int(task_info["prep"].get("failed") or 0)
                        if fail_cnt == 0:
                            task_info["prep"]["downloaded"] = max(
                                int(task_info["prep"].get("downloaded") or 0),
                                max(0, tot - skip),
                            )
                        task_info["prep"]["overall_pct"] = 100
                        task_info["prep"]["current_file"] = None
                    if auto_terminate:
                        task_info["phase"] = "terminating"
                        try:
                            await terminate_pod(pod_id, api_key)
                            task_info["terminated"] = True
                        except Exception as exc:
                            task_info["error"] = f"Auto-terminate failed: {exc}"
                    task_info["phase"] = "completed"
                    return
                if st in {"error", "partial"}:
                    if auto_terminate:
                        task_info["phase"] = "terminating"
                        try:
                            await terminate_pod(pod_id, api_key)
                            task_info["terminated"] = True
                        except Exception as exc:
                            task_info["error"] = f"Auto-terminate failed: {exc}"
                    task_info["phase"] = "partial" if st == "partial" else "failed"
                    if prep_file and prep_file.get("error"):
                        task_info["error"] = str(prep_file["error"])
                    return
            except Exception:
                # Pod may still be booting / proxy not yet ready
                task_info["updatedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
    except asyncio.CancelledError:
        task_info["phase"] = "cancelled"
        raise


async def start_storage_populate(
    spec: dict[str, Any],
    api_key: str | None = None,
    auto_terminate: bool = True,
) -> dict[str, Any]:
    """Create a CPU Pod to auto-populate/maintain a Network Volume and monitor it until auto-termination."""
    pod_spec = dict(spec)
    raw_maint = pod_spec.pop("maintenance", None)
    env = dict(pod_spec.get("env") or {})
    env["VOLUME_READ_ONLY"] = "false"

    maintenance_opts: dict[str, Any] | None = None
    if isinstance(raw_maint, dict) and (
        raw_maint.get("dry_run")
        or raw_maint.get("prune_models")
        or raw_maint.get("clean_cache")
        or raw_maint.get("missing_only") is False
    ):
        env["VOLUME_AUTOPOPULATE"] = "false"
        maintenance_opts = {
            "profiles": env.get("MODEL_PROFILES") or "core",
            "missing_only": bool(raw_maint.get("missing_only", True)),
            "dry_run": bool(raw_maint.get("dry_run", False)),
            "prune_models": bool(raw_maint.get("prune_models", False)),
            "clean_cache": bool(raw_maint.get("clean_cache", False)),
        }
    else:
        env["VOLUME_AUTOPOPULATE"] = "true"

    pod_spec["env"] = _inject_download_acceleration_env(env)
    is_gpu_populate = (
        str(pod_spec.get("computeType") or "").strip().upper() == "GPU"
        or isinstance(pod_spec.get("gpu"), dict)
        or bool(pod_spec.get("gpuTypeIds"))
    )
    if is_gpu_populate:
        pod_spec["computeType"] = "GPU"
        pod_spec.pop("cpu", None)
        pod_spec.pop("cpuFlavorIds", None)
        pod_spec.setdefault("disk", 10)
    else:
        if "cpu" not in pod_spec and not pod_spec.get("cpuFlavorIds"):
            pod_spec["computeType"] = "CPU"
        pod_spec.pop("gpuTypeIds", None)
        pod_spec.pop("gpuCount", None)
        pod_spec.pop("gpu", None)

    image_ref = str(pod_spec.get("image") or pod_spec.get("imageName") or "").strip()
    is_generic_cpu = bool(image_ref) and not _is_iviai_server_image(image_ref)
    if is_generic_cpu and not pod_spec.get("cmd"):
        bootstrap = _build_generic_populate_script(
            env.get("MODEL_PROFILES") or "core",
            maintenance_opts,
            auto_terminate=auto_terminate,
        )
        pod_spec["entrypoint"] = ["/bin/bash", "-lc"]
        pod_spec["cmd"] = [bootstrap]

    created = await create_pod(pod_spec, api_key)
    pod_id = str(created.get("id") or "").strip()
    if not pod_id:
        raise RuntimeError(f"RunPod create_pod did not return an id: {created}")

    net_vol_id = str(pod_spec.get("networkVolumeId") or "")
    if not net_vol_id:
        net_mounts = (pod_spec.get("mounts") or {}).get("network") if isinstance(pod_spec.get("mounts"), dict) else None
        if isinstance(net_mounts, list) and net_mounts and isinstance(net_mounts[0], dict):
            net_vol_id = str(net_mounts[0].get("volumeId") or "")

    info: dict[str, Any] = {
        "podId": pod_id,
        "podName": pod_spec.get("name") or pod_id,
        "networkVolumeId": net_vol_id,
        "profiles": env.get("MODEL_PROFILES") or "",
        "autoTerminate": auto_terminate,
        "isGenericCpu": is_generic_cpu,
        "maintenanceOpts": maintenance_opts,
        "phase": "booting",
        "terminated": False,
        "prep": None,
        "logs": [],
        "error": None,
        "startedAt": dt.datetime.now(dt.timezone.utc).isoformat(),
        "updatedAt": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    _POPULATE_TASKS[pod_id] = info
    _save_populate_tasks()
    _POPULATE_BG[pod_id] = asyncio.create_task(
        _monitor_populate_task(
            pod_id,
            api_key,
            auto_terminate,
            maintenance_opts,
            is_generic_cpu=is_generic_cpu,
        )
    )
    return info


def register_ephemeral_pod_monitor(
    pod_id: str,
    spec: dict[str, Any],
    api_key: str | None = None,
) -> dict[str, Any]:
    """Attach the live populate monitor to an ephemeral Pod (auto_terminate=False)."""
    pid = str(pod_id or "").strip()
    env = spec.get("env") if isinstance(spec.get("env"), dict) else {}
    info: dict[str, Any] = {
        "podId": pid,
        "podName": str(spec.get("name") or pid),
        "networkVolumeId": "",
        "profiles": str(env.get("MODEL_PROFILES") or ""),
        "autoTerminate": False,
        "isGenericCpu": False,
        "maintenanceOpts": None,
        "phase": "booting",
        "terminated": False,
        "prep": None,
        "logs": [],
        "error": None,
        "startedAt": dt.datetime.now(dt.timezone.utc).isoformat(),
        "updatedAt": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    _POPULATE_TASKS[pid] = info
    _save_populate_tasks()
    _POPULATE_BG[pid] = asyncio.create_task(
        _monitor_populate_task(
            pid,
            api_key,
            auto_terminate=False,
            maintenance_opts=None,
            is_generic_cpu=False,
        )
    )
    return info


async def resume_populate_monitors(api_key: str | None = None) -> int:
    """Resume active populate monitors after a backend restart, or reconcile Pods that exited offline."""
    _load_populate_tasks()
    key = get_runpod_api_key(api_key)
    if not key:
        return 0
    resumed = 0
    changed = False
    for pod_id, info in list(_POPULATE_TASKS.items()):
        if info.get("phase") not in {"booting", "populating", "terminating"}:
            continue
        existing = _POPULATE_BG.get(pod_id)
        if existing and not existing.done():
            continue
        pod_st = await _fetch_pod_status_v2(pod_id, key)
        if pod_st in {"RUNNING", "CREATED", "STARTING", "RESTARTING"}:
            _POPULATE_BG[pod_id] = asyncio.create_task(
                _monitor_populate_task(
                    pod_id,
                    key,
                    auto_terminate=bool(info.get("autoTerminate", True)),
                    maintenance_opts=info.get("maintenanceOpts") if isinstance(info.get("maintenanceOpts"), dict) else None,
                    is_generic_cpu=bool(info.get("isGenericCpu", False)),
                )
            )
            resumed += 1
        else:
            joined = ""
            try:
                v2_lines = await _fetch_v2_log_snapshot(
                    f"https://api.runpod.io/v2/pods/{pod_id}/logs",
                    key,
                    tail=80,
                )
                joined = "\n".join(v2_lines)
            except Exception:
                joined = ""
            info["terminated"] = True
            info["updatedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
            if "IVIAI_POPULATE_DONE:ok" in joined or "populate: done" in joined.lower():
                info["phase"] = "completed"
                vol_id_done = str(info.get("networkVolumeId") or "").strip()
                prof_list = [p.strip() for p in str(info.get("profiles") or "").split(",") if p.strip()]
                if vol_id_done and prof_list:
                    merged_profs = record_volume_profiles(vol_id_done, prof_list)
                    await sync_volume_profile_tags(vol_id_done, merged_profs, api_key=key)
            else:
                info["phase"] = "partial"
                info["error"] = (
                    "Pod encerrado enquanto o backend estava offline. Podem ter ocorrido erros "
                    "durante a carga dos modelos e ela poderá ter que ser refeita (use 'Retomar faltantes' para validar)."
                )
            changed = True
    if changed or resumed:
        _save_populate_tasks()
    return resumed


def get_storage_populate_tasks() -> list[dict[str, Any]]:
    _load_populate_tasks()
    return sorted(_POPULATE_TASKS.values(), key=lambda x: x.get("startedAt") or "", reverse=True)


def dismiss_storage_populate_task(pod_id: str) -> dict[str, Any]:
    """Remove a finished/dismissed populate task from memory and populate_tasks.json."""
    _load_populate_tasks()
    pid = str(pod_id or "").strip()
    removed = _POPULATE_TASKS.pop(pid, None)
    bg = _POPULATE_BG.pop(pid, None)
    if bg and not bg.done():
        bg.cancel()
    _save_populate_tasks()
    return {"dismissed": removed is not None, "podId": pid}


async def cancel_storage_populate(pod_id: str, api_key: str | None = None) -> dict[str, Any]:
    bg = _POPULATE_BG.pop(pod_id, None)
    if bg and not bg.done():
        bg.cancel()
    await terminate_pod(pod_id, api_key)
    info = _POPULATE_TASKS.get(pod_id)
    if info:
        info["phase"] = "cancelled"
        info["terminated"] = True
        info["updatedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
    return info or {"podId": pod_id, "phase": "cancelled", "terminated": True}


class RunPodClient:
    def __init__(
        self,
        endpoint_id: str | None = None,
        api_key: str | None = None,
        base_url: str | None = None,
        pod_token: str | None = None,
    ):
        self.api_key = get_runpod_api_key(api_key)
        self._explicit_pod_token = (pod_token or "").strip() if pod_token is not None else None
        if base_url:
            self.base_url = base_url.rstrip("/")
        else:
            endpoint_id = endpoint_id or SETTINGS.runpod_endpoint_id
            self.base_url = runpod_base_url_for(endpoint_id)
        self._session: aiohttp.ClientSession | None = None

    async def _session_or_new(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=120),
            )
        return self._session

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()
            self._session = None

    async def _auth_headers(self, *, force_refresh: bool = False) -> dict[str, str]:
        if self._is_serverless():
            return {"Authorization": f"Bearer {self.api_key}"} if self.api_key else {}
        if self._explicit_pod_token is not None:
            return pod_auth_headers(self._explicit_pod_token)
        token = await resolve_pod_token(
            self.base_url,
            api_key=self.api_key,
            force_refresh=force_refresh,
        )
        return pod_auth_headers(token)

    async def _request(self, method: str, path: str, **kwargs) -> dict[str, Any]:
        session = await self._session_or_new()
        extra_headers = kwargs.pop("headers", None) or {}
        auth_headers = await self._auth_headers()
        for attempt in range(2):
            merged_headers = {**auth_headers, **extra_headers}
            async with session.request(
                method,
                f"{self.base_url}{path}",
                headers=merged_headers,
                **kwargs,
            ) as response:
                body = await response.text()
                if (
                    response.status == 401
                    and attempt == 0
                    and not self._is_serverless()
                    and self._explicit_pod_token is None
                    and extract_runpod_pod_id(self.base_url)
                ):
                    refreshed = await self._auth_headers(force_refresh=True)
                    if refreshed != auth_headers:
                        auth_headers = refreshed
                        continue
                if not response.ok:
                    raise RuntimeError(f"RunPod {response.status}: {body[:500]}")
                try:
                    return json.loads(body)
                except json.JSONDecodeError:
                    raise RuntimeError(f"RunPod returned non-JSON response: {body[:500]}")
        raise RuntimeError("RunPod 401: Unauthorized")

    async def run(self, job_input: dict[str, Any]) -> str:
        """Queue a job; returns the RunPod job id."""
        body: dict[str, Any] = {"input": job_input}
        s3 = SETTINGS.resolved_s3_config()
        if s3:
            body["s3Config"] = s3
        result = await self._request("POST", "/run", json=body)
        job_id = result.get("id")
        if not job_id:
            raise RuntimeError(f"RunPod /run did not return a job id: {result}")
        return job_id

    async def status(self, job_id: str, *, lite: bool = False) -> dict[str, Any]:
        path = f"/status/{job_id}?lite=1" if (lite and not self._is_serverless()) else f"/status/{job_id}"
        return await self._request(
            "GET",
            path,
            timeout=aiohttp.ClientTimeout(total=45, sock_connect=10, sock_read=15),
        )

    async def cancel(self, job_id: str) -> dict[str, Any]:
        return await self._request("POST", f"/cancel/{job_id}")

    def _is_serverless(self) -> bool:
        return is_runpod_platform_url(self.base_url)

    async def health(self) -> dict[str, Any]:
        """Query worker health (GET /health on Pod, POST /runsync action=health on Serverless)."""
        if not self._is_serverless():
            return await self._request("GET", "/health")
        res = await self._request("POST", "/runsync", json={"input": {"action": "health"}})
        out = res.get("output")
        return out if isinstance(out, dict) else res

    async def get_object_info(self, node_class: str | None = None) -> dict[str, Any]:
        """Query ComfyUI /object_info via Pod HTTP or Serverless runsync action."""
        if not self._is_serverless():
            path = f"/object_info/{urllib.parse.quote(node_class, safe='')}" if node_class else "/object_info"
            return await self._request("GET", path)
        inp: dict[str, Any] = {"action": "object_info"}
        if node_class:
            inp["node_class"] = node_class
        res = await self._request("POST", "/runsync", json={"input": inp})
        if res.get("status") == "FAILED" or res.get("error"):
            raise RuntimeError(f"RunPod object_info failed: {res.get('error') or res}")
        out = res.get("output")
        if isinstance(out, dict) and isinstance(out.get("object_info"), dict):
            return out["object_info"]
        if isinstance(out, dict):
            return out
        raise RuntimeError(f"RunPod object_info returned unexpected payload: {res}")

    async def wait_for_completion(
        self,
        job_id: str,
        timeout: float | None = None,
        poll_interval: float | None = None,
    ) -> dict[str, Any]:
        """Poll /status until a terminal state; returns the full status payload."""
        timeout = timeout or SETTINGS.runpod_job_timeout
        poll_interval = poll_interval or SETTINGS.runpod_poll_interval
        loop = asyncio.get_event_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            result = await self.status(job_id)
            state = result.get("status", "")
            if state in TERMINAL_STATES:
                return result
            await asyncio.sleep(poll_interval)
        return {"id": job_id, "status": "TIMED_OUT", "error": f"job exceeded {timeout}s"}


async def get_account_balance(api_key: str | None = None) -> dict[str, Any]:
    """Fetch RunPod account balance via REST v2 (/v2/billing/balance) with GraphQL fallback."""
    key = get_runpod_api_key(api_key)
    if not key:
        raise RuntimeError("RunPod API key not set")

    headers = {"Authorization": f"Bearer {key}"}
    timeout = aiohttp.ClientTimeout(total=15)
    async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
        rest_error: str | None = None
        try:
            async with session.get("https://api.runpod.io/v2/billing/balance") as resp:
                body = await resp.text()
                if resp.ok:
                    data = json.loads(body) if body else {}
                    if isinstance(data, dict) and data.get("balanceAmount") is not None:
                        return {
                            "balance_usd": float(data["balanceAmount"]),
                            "billing_mode": str(data.get("billingMode") or "") or None,
                            "spend_per_hr": None,
                            "source": "rest_v2",
                        }
                    rest_error = f"RunPod REST v2 missing balanceAmount: {body[:200]}"
                else:
                    rest_error = f"RunPod REST v2 HTTP {resp.status}: {body[:200]}"
        except Exception as exc:
            rest_error = str(exc)

        # Fallback to GraphQL myself query
        gql_payload = {"query": "query { myself { clientBalance currentSpendPerHr } }"}
        async with session.post("https://api.runpod.io/graphql", json=gql_payload) as resp:
            body = await resp.text()
            if not resp.ok:
                raise RuntimeError(f"{rest_error or 'RunPod REST v2 failed'}; GraphQL HTTP {resp.status}: {body[:200]}")
            data = json.loads(body) if body else {}
            myself = data.get("data", {}).get("myself") if isinstance(data, dict) else None
            if not isinstance(myself, dict) or myself.get("clientBalance") is None:
                raise RuntimeError(rest_error or f"RunPod GraphQL missing clientBalance: {body[:200]}")
            spend = myself.get("currentSpendPerHr")
            return {
                "balance_usd": float(myself["clientBalance"]),
                "billing_mode": None,
                "spend_per_hr": float(spend) if spend is not None else None,
                "source": "graphql",
            }
