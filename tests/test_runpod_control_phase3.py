import json
from fastapi.testclient import TestClient

from forgehub_backend import config as cfg, runpod_client
from forgehub_backend.config import SETTINGS
from forgehub_backend.main import app


def test_phase3_routes_free_logs_volumes_pods_serverless_preflight(tmp_path, monkeypatch):
    monkeypatch.setattr(SETTINGS, "storage_dir", tmp_path)
    wf_dir = SETTINGS.custom_workflows_dir
    wf_dir.mkdir(parents=True, exist_ok=True)
    (wf_dir / "wf1.json").write_text(json.dumps({"1": {"class_type": "KSampler", "inputs": {}}}), encoding="utf-8")

    async def fake_free(ep, *, unload_models=True, free_memory=True, api_key=None):
        return {"freed": True, "system": {"vram_free_mb": 48000}}

    async def fake_logs(ep, *, tail=200, api_key=None):
        return {"lines": ["Ready"], "prep": None}

    async def fake_vols(api_key=None):
        return [{"id": "vol1", "name": "Main Vol", "size": 200, "datacenter": "eu-ro-1"}]

    async def fake_create_vol(name, size_gb, dc, tier="STANDARD", api_key=None):
        return {"id": "vol_new", "name": name, "size": size_gb, "dataCenterId": dc}

    async def fake_create_pod(spec, api_key=None):
        return {"id": "pod_new", "name": spec.get("name")}

    async def fake_term_pod(pod_id, api_key=None):
        return {"podId": pod_id, "action": "terminate"}

    async def fake_create_sv(spec, api_key=None):
        return {"id": "sv_new", "name": spec.get("name")}

    monkeypatch.setattr(runpod_client, "free_pod_vram", fake_free)
    monkeypatch.setattr(runpod_client, "get_pod_logs", fake_logs)
    monkeypatch.setattr(runpod_client, "list_network_volumes", fake_vols)
    monkeypatch.setattr(runpod_client, "create_network_volume", fake_create_vol)
    monkeypatch.setattr(runpod_client, "create_pod", fake_create_pod)
    monkeypatch.setattr(runpod_client, "terminate_pod", fake_term_pod)
    monkeypatch.setattr(runpod_client, "create_serverless_endpoint", fake_create_sv)

    with TestClient(app) as client:
        r_free = client.post("/runpod/pod/free", json={"endpoint_id": "https://p1-8000.proxy.runpod.net"})
        assert r_free.status_code == 200
        assert r_free.json()["freed"] is True

        r_logs = client.get("/runpod/pod/logs?endpoint_id=https://p1-8000.proxy.runpod.net")
        assert r_logs.status_code == 200
        assert r_logs.json()["lines"] == ["Ready"]

        r_vols = client.get("/runpod/volumes")
        assert r_vols.status_code == 200
        assert len(r_vols.json()["volumes"]) == 1

        r_cvol = client.post("/runpod/volumes", json={"name": "v2", "size_gb": 100, "datacenter_id": "EU-RO-1"})
        assert r_cvol.status_code == 200
        assert r_cvol.json()["id"] == "vol_new"

        r_cpod = client.post("/runpod/pods", json={"spec": {"name": "cpu-maint"}})
        assert r_cpod.status_code == 200
        assert r_cpod.json()["id"] == "pod_new"

        r_term = client.request("DELETE", "/runpod/pods/pod_new", json={"confirm_name": "cpu-maint"})
        assert r_term.status_code == 200
        assert r_term.json()["action"] == "terminate"

        r_csv = client.post("/runpod/serverless", json={"spec": {"name": "sv-1"}})
        assert r_csv.status_code == 200
        assert r_csv.json()["id"] == "sv_new"

        r_pre = client.post("/workflows/wf1/preflight?endpoint_id=ep_sv")
        assert r_pre.status_code == 200
        assert r_pre.json()["ready"] is True
        assert r_pre.json()["node_count"] == 1

        r_man = client.get("/runpod/manifests")
        assert r_man.status_code == 200
        assert len(r_man.json()["profiles"]) >= 1


def test_docker_tags_and_hardware_catalog_routes(monkeypatch):
    async def fake_tags(repository="marcoscmonteiro/runpod-forgehub", prefix="runpod-forgehub-v", force=False):
        return {
            "repository": repository,
            "prefix": prefix,
            "tags": [
                {
                    "tag": "runpod-forgehub-v1.8.1",
                    "image": f"{repository}:runpod-forgehub-v1.8.1",
                    "lastUpdated": "2026-12-21T18:31:16Z",
                    "sizeBytes": 8928430311,
                }
            ],
        }

    async def fake_hw(product="pod", datacenter_id="", api_key=None, force=False):
        return {
            "product": product,
            "datacenterId": datacenter_id.upper(),
            "gpus": [
                {
                    "id": "NVIDIA RTX A6000",
                    "displayName": "RTX A6000",
                    "memoryInGb": 48,
                    "pricePerHr": 0.49,
                    "stockStatus": "High",
                    "available": True,
                    "poolId": None,
                }
            ],
            "cpus": [
                {
                    "id": "cpu3c-2-4",
                    "displayName": "CPU3 Compute 2 vCPU · 4 GB RAM",
                    "vcpuCount": 2,
                    "memoryInGb": 4,
                    "pricePerHr": None,
                    "stockStatus": "High",
                    "available": True,
                }
            ],
            "serverlessPools": [],
            "warnings": [],
        }

    monkeypatch.setattr(runpod_client, "list_forgehub_docker_tags", fake_tags)
    monkeypatch.setattr(runpod_client, "list_runpod_hardware", fake_hw)

    with TestClient(app) as client:
        r_tags = client.get("/runpod/docker-tags")
        assert r_tags.status_code == 200
        assert r_tags.json()["tags"][0]["tag"] == "runpod-forgehub-v1.8.1"

        r_hw = client.get("/runpod/catalog/hardware?product=pod&datacenter_id=EU-RO-1")
        assert r_hw.status_code == 200
        data = r_hw.json()
        assert data["datacenterId"] == "EU-RO-1"
        assert data["gpus"][0]["available"] is True
        assert data["cpus"][0]["id"] == "cpu3c-2-4"


def test_datacenters_volume_min_10gb_and_populate_routes(monkeypatch):
    async def fake_dcs(api_key=None, force=False):
        return [
            {
                "id": "EU-RO-1",
                "name": "EU-RO-1",
                "region": "EUROPE",
                "globalNetwork": True,
                "s3Supported": True,
                "networkVolumeTypes": ["STANDARD"],
                "networkVolumePrice": {"standardPerGbMonth": 0.09},
                "gpuAvailability": [],
            }
        ]

    async def fake_start_pop(spec, api_key=None, auto_terminate=True):
        return {
            "podId": "pop_1",
            "podName": spec.get("name") or "pop_1",
            "networkVolumeId": spec.get("networkVolumeId") or "",
            "profiles": (spec.get("env") or {}).get("MODEL_PROFILES", ""),
            "autoTerminate": auto_terminate,
            "phase": "booting",
            "terminated": False,
            "prep": None,
            "logs": [],
            "error": None,
            "startedAt": "2026-12-21T00:00:00Z",
            "updatedAt": "2026-12-21T00:00:00Z",
        }

    monkeypatch.setattr(runpod_client, "list_runpod_datacenters", fake_dcs)
    monkeypatch.setattr(runpod_client, "start_storage_populate", fake_start_pop)

    # Verify REST v2 GPU parser & serverless pool grouping
    sample_raw = [
        {
            "id": "NVIDIA GeForce RTX 5090",
            "name": "RTX 5090",
            "memory": 32,
            "pool": "ADA_32_PRO",
            "availability": "MEDIUM",
            "price": {"secure": 0.89, "serverless": 1.89},
            "dataCenters": [{"id": "EU-RO-1", "availability": "LOW"}],
        }
    ]
    parsed = runpod_client._parse_catalog_gpus(sample_raw, "serverless", "EU-RO-1")
    assert parsed[0]["memoryInGb"] == 32
    assert parsed[0]["stockStatus"] == "Low"
    assert parsed[0]["pricePerHr"] == 1.89
    pools = runpod_client._build_serverless_pools(parsed)
    assert pools[0]["id"] == "ADA_32_PRO"
    assert pools[0]["generation"] == "latest"

    with TestClient(app) as client:
        r_dcs = client.get("/runpod/catalog/datacenters")
        assert r_dcs.status_code == 200
        assert r_dcs.json()["dataCenters"][0]["id"] == "EU-RO-1"

        r_bad_vol = client.post("/runpod/volumes", json={"name": "too-small", "size_gb": 5, "datacenter_id": "EU-RO-1"})
        assert r_bad_vol.status_code in (400, 422)

        r_pop = client.post(
            "/runpod/storage/populate",
            json={"spec": {"name": "pop", "networkVolumeId": "vol1", "env": {"MODEL_PROFILES": "core"}}},
        )
        assert r_pop.status_code == 200
        assert r_pop.json()["podId"] == "pop_1"


def test_serverless_workers_and_logs_routes(monkeypatch):
    async def fake_workers(endpoint_id, *, api_key=None):
        return [{"id": "w_1", "status": "RUNNING", "gpuType": "RTX 4090", "startedAt": "2026-12-21T00:00:00Z"}]

    async def fake_worker_logs(endpoint_id, worker_id, *, tail=200, api_key=None):
        return {"lines": ["INFO worker started", "ERROR oom"], "workerId": worker_id, "endpointId": endpoint_id}

    monkeypatch.setattr(runpod_client, "list_serverless_workers", fake_workers)
    monkeypatch.setattr(runpod_client, "get_serverless_worker_logs", fake_worker_logs)

    with TestClient(app) as client:
        r_w = client.get("/runpod/serverless/ep_1/workers")
        assert r_w.status_code == 200
        assert r_w.json()["workers"][0]["id"] == "w_1"

        r_l = client.get("/runpod/serverless/ep_1/workers/w_1/logs")
        assert r_l.status_code == 200
        assert len(r_l.json()["lines"]) == 2


def test_volume_extend_delete_and_global_volumes_routes(monkeypatch):
    async def fake_update_vol(vid, *, name=None, size_gb=None, api_key=None):
        return {"id": vid, "name": name, "size": size_gb}

    async def fake_delete_vol(vid, api_key=None):
        return {"id": vid, "deleted": True}

    async def fake_list_gv(api_key=None):
        return [{"id": "gv_1", "name": "shared-models", "sizeBytes": None, "createdAt": ""}]

    async def fake_create_gv(name, api_key=None):
        return {"id": "gv_new", "name": name}

    async def fake_update_gv(vid, name, api_key=None):
        return {"id": vid, "name": name}

    async def fake_delete_gv(vid, api_key=None):
        return {"id": vid, "deleted": True}

    monkeypatch.setattr(runpod_client, "update_network_volume", fake_update_vol)
    monkeypatch.setattr(runpod_client, "delete_network_volume", fake_delete_vol)
    monkeypatch.setattr(runpod_client, "list_global_volumes", fake_list_gv)
    monkeypatch.setattr(runpod_client, "create_global_volume", fake_create_gv)
    monkeypatch.setattr(runpod_client, "update_global_volume", fake_update_gv)
    monkeypatch.setattr(runpod_client, "delete_global_volume", fake_delete_gv)

    with TestClient(app) as client:
        r_ext = client.patch("/runpod/volumes/vol1", json={"size_gb": 200, "name": "vol1-big"})
        assert r_ext.status_code == 200
        assert r_ext.json()["size"] == 200

        r_del_fail = client.request("DELETE", "/runpod/volumes/vol1", json={"confirm_name": ""})
        assert r_del_fail.status_code == 400

        r_del = client.request("DELETE", "/runpod/volumes/vol1", json={"confirm_name": "vol1-big"})
        assert r_del.status_code == 200
        assert r_del.json()["deleted"] is True

        r_gv_list = client.get("/runpod/global-volumes")
        assert r_gv_list.status_code == 200
        assert r_gv_list.json()["volumes"][0]["id"] == "gv_1"

        r_gv_new = client.post("/runpod/global-volumes", json={"name": "global-data"})
        assert r_gv_new.status_code == 200
        assert r_gv_new.json()["id"] == "gv_new"

        r_gv_ren = client.patch("/runpod/global-volumes/gv_new", json={"name": "global-data-2"})
        assert r_gv_ren.status_code == 200
        assert r_gv_ren.json()["name"] == "global-data-2"

        r_gv_del = client.request("DELETE", "/runpod/global-volumes/gv_new", json={"confirm_name": "global-data-2"})
        assert r_gv_del.status_code == 200
        assert r_gv_del.json()["deleted"] is True


def test_serverless_rename_and_delete_routes(monkeypatch):
    async def fake_ren(ep_id, name, api_key=None):
        return {"id": ep_id, "name": name}

    async def fake_del(ep_id, api_key=None):
        return {"id": ep_id, "deleted": True}

    monkeypatch.setattr(runpod_client, "rename_serverless_endpoint", fake_ren)
    monkeypatch.setattr(runpod_client, "delete_serverless_endpoint", fake_del)

    with TestClient(app) as client:
        r_ren = client.patch("/runpod/serverless/ep_1", json={"name": "ep-renamed"})
        assert r_ren.status_code == 200
        assert r_ren.json()["name"] == "ep-renamed"

        r_del_fail = client.request("DELETE", "/runpod/serverless/ep_1", json={"confirm_name": ""})
        assert r_del_fail.status_code == 400

        r_del = client.request("DELETE", "/runpod/serverless/ep_1", json={"confirm_name": "ep-renamed"})
        assert r_del.status_code == 200
        assert r_del.json()["deleted"] is True


def test_v2_pod_normalization_cpu_templates_and_generic_populate(monkeypatch):
    monkeypatch.setattr(SETTINGS, "runpod_default_container_disk_gb", 15)
    # Legacy v1 pod spec -> v2 CreatePodRequest
    cpu_norm = runpod_client._normalize_pod_create_spec({
        "name": "pop-cpu",
        "imageName": "runpod/base:3.1.1-ubuntu2404",
        "computeType": "CPU",
        "cpuFlavorIds": ["cpu3c"],
        "networkVolumeId": "vol_123",
        "dataCenterIds": ["AP-IN-1"],
        "maintenance": {"missing_only": True},
    })
    assert cpu_norm["image"] == "runpod/base:3.1.1-ubuntu2404"
    assert cpu_norm["cpu"] == {"id": "cpu3c", "vcpuCount": 2}
    assert cpu_norm["disk"] == 10
    assert cpu_norm["mounts"] == {"network": [{"volumeId": "vol_123", "path": "/workspace"}]}
    for legacy_key in ("imageName", "computeType", "cpuFlavorIds", "networkVolumeId", "maintenance", "gpu"):
        assert legacy_key not in cpu_norm

    gpu_norm = runpod_client._normalize_pod_create_spec({
        "name": "gpu-1",
        "imageName": "marcoscmonteiro/iviai-server:latest",
        "gpuTypeIds": ["NVIDIA RTX A6000"],
        "gpuCount": 2,
        "networkVolumeId": "vol_456",
    }, api_key="rpa_test_pod_key")
    assert gpu_norm["image"] == "marcoscmonteiro/iviai-server:latest"
    assert gpu_norm["gpu"] == {"id": "NVIDIA RTX A6000", "count": 2, "minCudaVersion": "13.0"}
    assert gpu_norm["disk"] == 15
    assert gpu_norm["mounts"] == {"network": [{"volumeId": "vol_456", "path": "/workspace"}]}
    assert gpu_norm["env"]["POD_API_KEY"].startswith("iviai_pod_")
    assert gpu_norm["env"]["POD_API_KEY"] != "rpa_test_pod_key"
    assert "RUNPOD_API_KEY" not in gpu_norm["env"]

    sv_gpu_norm = runpod_client._normalize_serverless_create_spec({
        "name": "sv-gpu",
        "image": "marcoscmonteiro/iviai-server:iviai-server-v1.0",
        "gpu": {"pools": ["ADA_48_PRO"], "count": 1},
        "mounts": {"global": [{"volumeId": "gv_123"}]},
    })
    assert sv_gpu_norm["gpu"]["minCudaVersion"] == "13.0"
    assert sv_gpu_norm["mounts"] == {"global": [{"volumeId": "gv_123"}]}

    sv_norm = runpod_client._normalize_serverless_create_spec({
        "name": "sv-cpu",
        "image": "marcoscmonteiro/iviai-server:latest",
        "cpu": [{"cpu_type_id": "cpu3c", "vcpu_count": 4}],
        "flashboot": True,
        "networkVolumeId": "vol_789",
    })
    assert sv_norm["cpu"] == [{"id": "cpu3c", "vcpuCount": 4}]
    assert sv_norm["flashboot"] == "FLASHBOOT"
    assert sv_norm["networkVolumes"] == ["vol_789"]

    async def fake_cpu_tpls(api_key=None, force=False):
        return [
            {"id": "u24", "name": "Ubuntu 24.04", "image": "runpod/base:3.1.1-ubuntu2404", "disk": 10, "official": True},
        ]

    captured_specs = []

    async def fake_create_pod(spec, api_key=None):
        captured_specs.append(runpod_client._normalize_pod_create_spec(spec))
        return {"id": "pod_generic_1"}

    monkeypatch.setattr(runpod_client, "list_runpod_cpu_templates", fake_cpu_tpls)
    monkeypatch.setattr(runpod_client, "create_pod", fake_create_pod)

    with TestClient(app) as client:
        r_tpl = client.get("/runpod/catalog/cpu-templates")
        assert r_tpl.status_code == 200
        assert r_tpl.json()["templates"][0]["image"] == "runpod/base:3.1.1-ubuntu2404"

        r_pop = client.post("/runpod/storage/populate", json={
            "spec": {
                "name": "iviai-populate-storage",
                "image": "runpod/base:3.1.1-ubuntu2404",
                "cpu": {"id": "cpu3c", "vcpuCount": 2},
                "mounts": {"network": [{"volumeId": "vol_1", "path": "/runpod-volume"}]},
                "env": {"MODEL_PROFILES": "core,mmh3"},
            }
        })
        assert r_pop.status_code == 200
        assert r_pop.json()["podId"] == "pod_generic_1"
        assert captured_specs[-1]["entrypoint"] == ["/bin/bash", "-lc"]
        assert "update-models.sh" in captured_specs[-1]["cmd"][0]
        assert "--missing-only" in captured_specs[-1]["cmd"][0]
        assert "IVIAI_POPULATE_DONE" in captured_specs[-1]["cmd"][0]


def test_download_acceleration_settings_registries_and_env_injection(tmp_path, monkeypatch):
    monkeypatch.setattr(SETTINGS, "storage_dir", tmp_path)
    monkeypatch.setattr(SETTINGS, "settings_file", tmp_path / "settings.json")
    monkeypatch.setattr(cfg, "SETTINGS_FILE", tmp_path / "settings.json")

    async def fake_registries(api_key=None):
        return [{"id": "reg_dh1", "name": "dockerhub-main"}]

    monkeypatch.setattr(runpod_client, "list_runpod_registries", fake_registries)

    with TestClient(app) as client:
        r_put = client.put("/settings", json={
            "hf_token": "hf_secret_123",
            "github_token": "ghp_secret_456",
            "hf_fast_transfer": True,
            "runpod_registry_id": "reg_dh1",
        })
        assert r_put.status_code == 200
        body = r_put.json()
        assert body["hf_token_set"] is True
        assert body["github_token_set"] is True
        assert body["hf_fast_transfer"] is True
        assert body["runpod_registry_id"] == "reg_dh1"
        assert "hf_secret_123" not in json.dumps(body)
        assert "ghp_secret_456" not in json.dumps(body)

        r_reg = client.get("/runpod/registries")
        assert r_reg.status_code == 200
        assert r_reg.json()["registries"] == [{"id": "reg_dh1", "name": "dockerhub-main"}]

        pod_norm = runpod_client._normalize_pod_create_spec({
            "name": "pop-accel",
            "image": "runpod/base:3.1.1-ubuntu2404",
            "cpu": {"id": "cpu3c", "vcpuCount": 2},
        })
        assert pod_norm["registry"] == "reg_dh1"
        assert pod_norm["env"]["HF_TOKEN"] == "hf_secret_123"
        assert pod_norm["env"]["GITHUB_TOKEN"] == "ghp_secret_456"
        assert pod_norm["env"]["HF_HUB_ENABLE_HF_TRANSFER"] == "1"
        assert pod_norm["env"]["HF_HUB_DISABLE_XET"] == "1"

        # Cleanup tokens
        r_clear = client.put("/settings", json={"hf_token": "", "github_token": "", "runpod_registry_id": ""})
        assert r_clear.status_code == 200
        assert r_clear.json()["hf_token_set"] is False
        assert r_clear.json()["github_token_set"] is False
        assert r_clear.json()["runpod_registry_id"] == ""


def test_parse_populate_logs_resumed_progress_and_error_reasons():
    lines = [
        '[IVIAI_EVENT] {"event":"start","total":4,"profiles":"core,mmh3"}',
        '[1/4] OK       vae/ae.safetensors (present)',
        '[IVIAI_EVENT] {"event":"progress","index":1,"total":4,"downloaded":0,"skipped":1,"failed":0,"file":"vae/ae.safetensors"}',
        '[2/4] OK       clip/t5.safetensors (present)',
        '[IVIAI_EVENT] {"event":"progress","index":2,"total":4,"downloaded":0,"skipped":2,"failed":0,"file":"clip/t5.safetensors"}',
        '[3/4] RESUMING diffusion_models/big.safetensors',
        '[IVIAI_EVENT] {"event":"downloading","index":3,"total":4,"downloaded":0,"skipped":2,"failed":0,"file":"diffusion_models/big.safetensors","resuming":true}',
        '[#abc123 7.5GiB/15GiB(50%) CN:16 DL:120MiB ETA:1m02s]',
        'Download Results:',
        'Status Legend:',
        '[IVIAI_EVENT] {"event":"fail","index":3,"total":4,"downloaded":0,"skipped":2,"failed":1,"file":"diffusion_models/big.safetensors","reason":"Disco cheio no volume (No space left on device)"}',
    ]
    res = runpod_client._parse_populate_logs(lines)
    prep = res["prep"]
    assert prep is not None
    assert prep["total"] == 4
    assert prep["skipped"] == 2
    assert prep["failed"] == 1
    assert prep["overall_pct"] == 50  # 2 skipped out of 4
    assert prep["failed_models"] == ["diffusion_models/big.safetensors — Disco cheio no volume (No space left on device)"]
    assert "Disco cheio" in (res["error"] or "")
    assert all("Download Results:" not in l for l in res["clean_logs"])

    # In-flight resumed file progress (2 skipped + 50% of 3rd file = 2.5/4 -> 62% or 63%)
    mid = runpod_client._parse_populate_logs(lines[:-1])
    assert mid["prep"]["current_file"] == "diffusion_models/big.safetensors"
    assert mid["prep"]["resuming"] is True
    assert mid["prep"]["file_pct"] == 50
    assert mid["prep"]["speed"] == "120MiB"
    assert mid["prep"]["eta"] == "1m02s"
    assert mid["prep"]["overall_pct"] in (62, 63)

    # SSE id: filtering + fallback parsing when running older GitHub update-models.sh without [IVIAI_EVENT]
    assert runpod_client._parse_log_line("id: 2026-12-23T23:33:29.231042101Z") == ""
    assert runpod_client._parse_log_line("event: log") == ""
    legacy_lines = [
        "id: 2026-12-23T23:33:29.231042101Z",
        "[2026-12-23T23:33:20.000Z] [11/22] MISSING  diffusion_models/Sulphur3.safetensors",
        "[2026-12-23T23:33:29.231Z] *** Download Progress Summary as of Wed Dec 23 23:33:29 2026 ***",
        "[2026-12-23T23:33:29.231Z] ================================================================================",
        "[2026-12-23T23:33:29.231Z] FILE: /runpod-volume/models/diffusion_models/Sulphur3.safetensors.tmp",
        "[2026-12-23T23:33:29.232Z] [#a1b2c3 5.0GiB/10GiB(50%) CN:16 DL:95MiB ETA:54s]",
    ]
    fb = runpod_client._parse_populate_logs(legacy_lines)
    assert fb["prep"]["total"] == 22
    assert fb["prep"]["skipped"] == 10
    assert fb["prep"]["current_file"] == "diffusion_models/Sulphur3.safetensors"
    assert fb["prep"]["file_pct"] == 50
    assert fb["prep"]["overall_pct"] == 48  # (10 + 0.5) / 22 = 47.7% -> 48%
    assert all("id:" not in l and "Download Progress Summary" not in l and "====" not in l for l in fb["clean_logs"])


def test_runpod_billing_route_and_summary(monkeypatch):
    async def fake_billing(start_time=None, end_time=None, bucket_size="day", api_key=None):
        rec = runpod_client._summarize_billing_bucket({
            "startTime": "2026-12-22T00:00:00Z",
            "endTime": "2026-12-23T00:00:00Z",
            "totalAmount": 3.739,
            "podGpuAmount": 0,
            "podCpuAmount": 0.061,
            "podDiskAmount": 0,
            "serverlessGpuAmount": 3.315,
            "storageStandardAmount": 0.363,
            "endpointAmount": 0,
        })
        return {
            "records": [rec],
            "totals": rec,
            "query": {"startTime": start_time or "", "endTime": end_time or "", "bucketSize": bucket_size},
            "recordCount": 1,
        }

    monkeypatch.setattr(runpod_client, "get_billing_history", fake_billing)
    with TestClient(app) as client:
        r = client.get("/runpod/billing?start_time=2026-12-01&end_time=2026-12-23&bucket_size=day")
        assert r.status_code == 200
        data = r.json()
        assert data["recordCount"] == 1
        assert data["records"][0]["total"] == 3.739
        assert data["records"][0]["cpuCloud"] == 0.061
        assert data["records"][0]["serverless"] == 3.315
        assert data["records"][0]["storage"] == 0.363


def test_volume_profiles_and_offline_workflow_preflight(tmp_path, monkeypatch):
    monkeypatch.setattr(SETTINGS, "storage_dir", tmp_path)
    monkeypatch.setattr(SETTINGS, "runpod_api_key", "rpa_test_key")

    # Record only "core" on vol_1
    merged = runpod_client.record_volume_profiles("vol_1", ["core"])
    assert merged == ["core"]
    # Also merges RunPod native tags (both legacy name and v2 key/value formats)
    assert runpod_client.get_volume_profiles("vol_1", [{"name": "iviai:qwen21"}]) == ["qwen21", "core"]
    assert runpod_client.get_volume_profiles("vol_1", [{"key": "iviai:profiles", "value": "ltx25,qwen21"}]) == ["ltx25", "qwen21", "core"]

    # Create a custom workflow referencing a model from ltx25 (or mmh3)
    wf_dir = SETTINGS.custom_workflows_dir
    wf_dir.mkdir(parents=True, exist_ok=True)
    # Use a real model filename from manifests/mmh3.txt if present, or mock _load_manifest_model_to_profiles
    (wf_dir / "wf_mmh3.json").write_text(
        json.dumps({"1": {"class_type": "UNETLoader", "inputs": {"unet_name": "mmh3_model.safetensors"}}}),
        encoding="utf-8",
    )

    from forgehub_backend import main as main_mod
    monkeypatch.setattr(main_mod, "_load_manifest_model_to_profiles", lambda: {"mmh3_model.safetensors": {"mmh3"}})

    async def fake_eps(api_key=None, include_stopped=False):
        return ([{"id": "ep_sv_1", "name": "sv-1", "networkVolumeId": "vol_1", "networkVolumeName": "vol-core"}], [])

    monkeypatch.setattr(runpod_client, "list_endpoints_with_warnings", fake_eps)

    with TestClient(app) as client:
        r = client.post("/workflows/wf_mmh3/preflight?endpoint_id=ep_sv_1")
        assert r.status_code == 200
        d = r.json()
        assert d["ready"] is False
        assert d["missing_profiles"] == ["mmh3"]
        assert d["missing_models"] == ["mmh3_model.safetensors (perfil: mmh3)"]
        assert d["volume_profiles"] == ["core"]


def test_parse_catalog_cpus_per_datacenter_availability():
    raw = [
        {
            "id": "cpu3c",
            "group": "CPU3",
            "name": "Compute-Optimized",
            "ramGbPerVcpu": 2,
            "vcpu": {"min": 2},
            "price": {"securePerVcpu": 0.03},
            "dataCenters": [
                {"id": "EU-RO-1", "availability": "HIGH"},
                {"id": "US-KS-2", "availability": "NONE"},
            ],
        },
        {
            "id": "cpu5c",
            "group": "CPU5",
            "name": "Compute-Optimized",
            "ramGbPerVcpu": 2,
            "vcpu": {"min": 2},
            "price": {"securePerVcpu": 0.04},
            "dataCenters": [
                {"id": "EU-RO-1", "availability": "LOW"},
            ],
        },
    ]

    ro = runpod_client._parse_catalog_cpus(raw, "pod", "EU-RO-1")
    assert len(ro) == 2
    assert ro[0]["id"] == "cpu3c" and ro[0]["stockStatus"] == "High" and ro[0]["available"] is True
    assert ro[1]["id"] == "cpu5c" and ro[1]["stockStatus"] == "Low" and ro[1]["available"] is True

    ks = runpod_client._parse_catalog_cpus(raw, "pod", "US-KS-2")
    assert all(c["available"] is False and c["stockStatus"] == "None" for c in ks)

    tx = runpod_client._parse_catalog_cpus(raw, "pod", "US-TX-3")
    assert all(c["available"] is False and c["stockStatus"] == "None" for c in tx)


def test_start_storage_populate_gpu_fallback_and_cpu_default(monkeypatch):
    import asyncio
    captured: list[dict] = []

    async def fake_create_pod(spec, api_key=None):
        captured.append(dict(spec))
        return {"id": f"pod_{len(captured)}"}

    async def fake_monitor(*args, **kwargs):
        return None

    monkeypatch.setattr(runpod_client, "create_pod", fake_create_pod)
    monkeypatch.setattr(runpod_client, "_monitor_populate_task", fake_monitor)

    async def _run():
        # GPU fallback mode: keeps gpu, strips cpu, defaults disk=10, builds ubuntu bootstrap
        await runpod_client.start_storage_populate(
            {
                "name": "pop-gpu",
                "image": "runpod/base:3.1.1-ubuntu2404",
                "computeType": "GPU",
                "gpu": {"id": "NVIDIA RTX A4000", "count": 1},
                "mounts": {"network": [{"volumeId": "vol_nocpu", "path": "/workspace"}]},
                "dataCenterIds": ["US-KS-2"],
                "env": {"MODEL_PROFILES": "core"},
            },
            api_key="rpa_test",
            auto_terminate=True,
        )
        # Default CPU mode: keeps cpu, strips gpu
        await runpod_client.start_storage_populate(
            {
                "name": "pop-cpu",
                "image": "runpod/base:3.1.1-ubuntu2404",
                "cpu": {"id": "cpu3c", "vcpuCount": 2},
                "mounts": {"network": [{"volumeId": "vol_cpu", "path": "/workspace"}]},
                "dataCenterIds": ["EU-RO-1"],
                "env": {"MODEL_PROFILES": "core"},
            },
            api_key="rpa_test",
            auto_terminate=True,
        )

    asyncio.run(_run())
    assert len(captured) == 2
    gpu_spec, cpu_spec = captured
    assert gpu_spec["computeType"] == "GPU"
    assert gpu_spec["gpu"] == {"id": "NVIDIA RTX A4000", "count": 1}
    assert gpu_spec["disk"] == 10
    assert "cpu" not in gpu_spec
    assert gpu_spec.get("entrypoint") == ["/bin/bash", "-lc"]
    assert "update-models.sh" in (gpu_spec.get("cmd") or [""])[0]

    assert cpu_spec["cpu"] == {"id": "cpu3c", "vcpuCount": 2}
    assert "gpu" not in cpu_spec


def test_create_ephemeral_pod_registers_non_terminating_monitor(tmp_path, monkeypatch):
    monkeypatch.setattr(SETTINGS, "storage_dir", tmp_path)
    runpod_client._POPULATE_TASKS.clear()
    runpod_client._POPULATE_BG.clear()
    runpod_client._POPULATE_LOADED = False

    async def fake_create_pod(spec, api_key=None):
        name = spec.get("name", "")
        return {"id": "pod_eph_1" if "eph" in name else "pod_ro_1", "name": name}

    async def fake_monitor(*args, **kwargs):
        return None

    monkeypatch.setattr(runpod_client, "create_pod", fake_create_pod)
    monkeypatch.setattr(runpod_client, "_monitor_populate_task", fake_monitor)

    with TestClient(app) as client:
        r_eph = client.post("/runpod/pods", json={
            "spec": {
                "name": "iviai-eph-pod",
                "image": "marcoscmonteiro/iviai-server:v1.0",
                "gpu": {"id": "NVIDIA RTX A6000", "count": 1},
                "env": {"VOLUME_AUTOPOPULATE": "true", "MODEL_PROFILES": "core,mmh3"},
            },
        })
        assert r_eph.status_code == 200
        assert r_eph.json()["id"] == "pod_eph_1"

        r_ro = client.post("/runpod/pods", json={
            "spec": {
                "name": "iviai-ro-pod",
                "image": "marcoscmonteiro/iviai-server:v1.0",
                "gpu": {"id": "NVIDIA RTX A6000", "count": 1},
                "env": {"VOLUME_AUTOPOPULATE": "false"},
            },
        })
        assert r_ro.status_code == 200

        tasks = client.get("/runpod/storage/populate/status").json()["tasks"]
        ids = {t["podId"]: t for t in tasks}
        assert "pod_eph_1" in ids
        assert ids["pod_eph_1"]["autoTerminate"] is False
        assert ids["pod_eph_1"]["profiles"] == "core,mmh3"
        assert "pod_ro_1" not in ids


def test_parse_populate_logs_legacy_container_stdout():
    lines = [
        "14:04:33 populate: profiles=core,qwen21 free space on /workspace: 47G of 47G",
        "14:04:33 populate: [1/13] downloading rife425_ensemble_False_scale_1_sim.onnx -> models/onnx/",
        "14:04:34 populate: [2/13] downloading face_yolov8m.pt -> models/ultralytics/bbox/",
        "14:04:35 populate: [3/13] downloading sam_vit_b_01ec64.pth -> models/sams/",
        "14:04:45 populate: [4/13] downloading Qwen3.8-27B-Heretic-RVN-Q4_K_M.gguf -> models/LLM/GGUF/",
    ]
    parsed = runpod_client._parse_populate_logs(lines)
    prep = parsed["prep"]
    assert prep is not None
    assert prep["total"] == 13
    assert prep["downloaded"] == 3
    assert prep["current_file"] == "Qwen3.8-27B-Heretic-RVN-Q4_K_M.gguf"
    assert prep["overall_pct"] == 23

    lines.extend([
        "14:36:14 populate: [13/13] downloading elusarcas-qwen2-1-detailer-v1.safetensors -> models/loras/",
        "14:36:15 populate: done — /workspace/models",
    ])
    done_parsed = runpod_client._parse_populate_logs(lines)
    done_prep = done_parsed["prep"]
    assert done_prep["total"] == 13
    assert done_prep["downloaded"] == 13
    assert done_prep["overall_pct"] == 100
    assert done_prep["current_file"] is None


def test_runpod_control_center_settings_roundtrip(tmp_path, monkeypatch):
    from forgehub_backend import config as cfg_mod
    monkeypatch.setattr(cfg_mod, "SETTINGS_FILE", tmp_path / "settings.json")
    with TestClient(app) as client:
        r_put = client.put("/settings", json={
            "runpod_default_container_disk_gb": 15,
            "runpod_default_min_cuda": "13.0",
            "runpod_default_datacenter": "US-CA-2",
            "runpod_default_model_profiles": ["core", "qwen21"],
            "runpod_default_sv_workers_max": 3,
            "runpod_low_balance_warn_days": 10,
        })
        assert r_put.status_code == 200
        s = client.get("/settings").json()
        assert s["runpod_default_container_disk_gb"] == 15
        assert s["runpod_default_min_cuda"] == "13.0"
        assert s["runpod_default_datacenter"] == "US-CA-2"
        assert s["runpod_default_model_profiles"] == ["core", "qwen21"]
        assert s["runpod_default_sv_workers_max"] == 3
        assert s["runpod_low_balance_warn_days"] == 10


def test_clear_runpod_endpoint_overrides_env(tmp_path, monkeypatch):
    from forgehub_backend import config as cfg_mod
    settings_path = tmp_path / "settings.json"
    monkeypatch.setattr(cfg_mod, "SETTINGS_FILE", settings_path)
    monkeypatch.setattr(SETTINGS, "runpod_endpoint_id", "n8mikm8sb1k1vi")

    with TestClient(app) as client:
        r = client.put("/settings", json={"runpod_endpoint_id": ""})
        assert r.status_code == 200
        assert SETTINGS.runpod_endpoint_id == ""

    saved = json.loads(settings_path.read_text(encoding="utf-8"))
    assert saved["runpod_endpoint_id"] == ""

    # Simulate backend restart loading stale .env value then applying settings.json
    SETTINGS.runpod_endpoint_id = "n8mikm8sb1k1vi"
    cfg_mod.apply_overrides(saved)
    assert SETTINGS.runpod_endpoint_id == ""


def test_generic_populate_script_self_terminates_only_when_auto_terminate():
    cmd_auto = runpod_client._build_generic_populate_script("core", None, auto_terminate=True)
    assert "RUNPOD_POD_ID" in cmd_auto
    assert "runpodctl remove pod" in cmd_auto
    assert "/v2/pods/${RUNPOD_POD_ID}/action" in cmd_auto

    cmd_keep = runpod_client._build_generic_populate_script("core", None, auto_terminate=False)
    assert "runpodctl" not in cmd_keep
    assert "/v2/pods/" not in cmd_keep


def test_resume_populate_monitors_active_and_offline_terminated(tmp_path, monkeypatch):
    import asyncio
    monkeypatch.setattr(SETTINGS, "storage_dir", tmp_path)
    runpod_client._POPULATE_TASKS.clear()
    runpod_client._POPULATE_BG.clear()
    runpod_client._POPULATE_LOADED = False

    (tmp_path / "populate_tasks.json").write_text(
        json.dumps([
            {
                "podId": "pod_alive",
                "podName": "iviai-populate-alive",
                "networkVolumeId": "vol_1",
                "profiles": "core",
                "autoTerminate": True,
                "isGenericCpu": True,
                "phase": "populating",
                "terminated": False,
                "startedAt": "2026-12-25T20:00:00+00:00",
            },
            {
                "podId": "pod_gone",
                "podName": "iviai-populate-gone",
                "networkVolumeId": "vol_2",
                "profiles": "core,mmh3",
                "autoTerminate": True,
                "isGenericCpu": True,
                "phase": "populating",
                "terminated": False,
                "startedAt": "2026-12-25T19:00:00+00:00",
            },
        ]),
        encoding="utf-8",
    )

    async def fake_pod_status(pod_id, key):
        return "RUNNING" if pod_id == "pod_alive" else ""

    async def fake_logs(*args, **kwargs):
        return []

    async def fake_monitor(*args, **kwargs):
        return None

    monkeypatch.setattr(runpod_client, "_fetch_pod_status_v2", fake_pod_status)
    monkeypatch.setattr(runpod_client, "_fetch_v2_log_snapshot", fake_logs)
    monkeypatch.setattr(runpod_client, "_monitor_populate_task", fake_monitor)

    resumed = asyncio.run(runpod_client.resume_populate_monitors(api_key="rpa_test"))
    assert resumed == 1
    assert "pod_alive" in runpod_client._POPULATE_BG

    gone = runpod_client._POPULATE_TASKS["pod_gone"]
    assert gone["phase"] == "partial"
    assert gone["terminated"] is True
    assert "offline" in gone["error"].lower()
    assert "refeita" in gone["error"].lower() or "erros" in gone["error"].lower()

    with TestClient(app) as client:
        r_del = client.delete("/runpod/storage/populate/pod_gone")
        assert r_del.status_code == 200
        assert r_del.json()["dismissed"] is True
        tasks = client.get("/runpod/storage/populate/status").json()["tasks"]
        assert all(t["podId"] != "pod_gone" for t in tasks)

