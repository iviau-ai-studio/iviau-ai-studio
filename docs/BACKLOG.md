# Development Backlog

Self-contained pending items, technical debt, and next steps so any future prompt can resume work without prior chat history.

## Open Items

### [P1] Zero-Trust Per-Pod Secret (`POD_API_KEY` Isolation) & Unified RunPod Credential Provider (Phase 3 & Case C)
- **Type:** Security / Improvement
- **Status:** Open (Phases 1 & 2 Completed; Phase 3 & Case C Remaining)
- **Reference:** [`docs/Arquitetura de Autenticação e Comunicação com RunPod (API, CLI e Storage).md`](Arquitetura%20de%20Autentica%C3%A7%C3%A3o%20e%20Comunica%C3%A7%C3%A3o%20com%20RunPod%20(API%2C%20CLI%20e%20Storage).md) · `ADR-052`
- **Completed Scope (Phases 1 & 2):**
  - [x] **Phase 1 (`iviai-studio`):** Implemented `forgehub_backend/runpod_auth.py` (`get_runpod_api_key`, `is_runpod_platform_url`, `generate_pod_token`, `PodTokenStore` in `default_data_dir/pod_tokens.json`, `ingest_pods_env`, `resolve_pod_token`), switched `_inject_pod_runtime_env()` to per-Pod `iviai_pod_*` tokens, wired all 7 Pod call sites (`runpod_client.py`, `executor.py`, `main.py`) with 1-time 401 refresh retry and zero `RUNPOD_API_KEY` fallback, and updated `chat_proxy.py`/`main.py` host checks.
  - [x] **Phase 2 (`iviai-server`):** Removed `RUNPOD_API_KEY` fallback from `pod_server.py` (`rpa_` startup warning), added `_comfy_subprocess_env()` in `handler.py` stripping `POD_API_KEY`, `RUNPOD_API_KEY`, and `S3_*` credentials from ComfyUI's child process (preserving `HF_TOKEN`), and updated `redact_secrets()` for `iviai_pod_*` and `S3_ACCESS_SECRET`.
- **Remaining Deferred Scope (Phase 3 & Case C):**
  - **Phase 3 — Local Secret Hardening & Guided Onboarding:** Replace plaintext secret persistence (`settings.json` `runpod_api_key` and `pod_tokens.json`) with Windows DPAPI (`CryptProtectData`) encryption with graceful migration; upgrade onboarding with a direct link to `console.runpod.io/user/credentials`, visual 2-click creation guide, instant balance validation via `/v2/billing/balance`, and a `$0` credit top-up prompt; optionally auto-detect existing `~/.runpod/config.toml` via Python stdlib `tomllib` for advanced users (without bundling or requiring `rp login`, per `ADR-052`).
  - **Case C (Advanced) — Manual Pod/URL Token Entry (`PUT /runpod/pod-token`):** Allow advanced users to manually register a bearer token for Pods configured with `{{ RUNPOD_SECRET_* }}` placeholders or external/self-hosted/Vast.ai endpoints whose `POD_API_KEY` cannot be auto-discovered via `api.runpod.io`.
- **Acceptance Criteria:**
  - [ ] Encrypt `runpod_api_key` and `pod_tokens.json` with Windows DPAPI (`CryptProtectData`) with graceful migration from plaintext, and optionally detect `~/.runpod/config.toml` via stdlib `tomllib`.
  - [ ] Add guided RunPod credential onboarding (visual 2-click guide, live `/v2/billing/balance` check, and `$0` credit top-up prompt).
  - [ ] Add `PUT /runpod/pod-token` (and minimal UI entry) for `{{ RUNPOD_SECRET_* }}` and external/self-hosted/Vast.ai endpoints (Case C).

### [P1] Lay-User "Easy Mode" Cloud Experience & Zero-S3 Execution Strategy
- **Type:** Feature
- **Status:** Open (Proposal — Pending Decisions)
- **Reference:** [`docs/Arquitetura de Autenticação e Comunicação com RunPod (API, CLI e Storage).md`](Arquitetura%20de%20Autentica%C3%A7%C3%A3o%20e%20Comunica%C3%A7%C3%A3o%20com%20RunPod%20(API%2C%20CLI%20e%20Storage).md)
- **Context:**
  - **End Goal:** Make IVIai Studio effortless for non-technical ("lay") users — create a RunPod account, add credits, and let IVIai Studio provision Pods/Serverless, storage, and models for desired workflows — while preserving advanced infrastructure controls in **RunPod Control Center** (progressive disclosure).
  - **Serverless & S3 Access Key Bottleneck:** RunPod has no API or CLI to programmatically create S3 keys (`user_...` / `rps_...`), requiring manual Console creation. Code audit verified S3 is **not** needed for model loading (solved by auto-terminating CPU/GPU Populate Storage per `ADR-044`/`ADR-046`), **not** needed for Pods (`pod_server.py` serves large files via signed `/files/` URLs), and **not** needed for small Serverless outputs (< 10 MB inline, e.g., most images). S3 is **only** required for Serverless outputs > 10–15 MB (videos).
  - **Evaluated Architectural Options:**
    - **Option A (Recommended 1st Line) — Pod-First with Managed Auto-Sleep:** Easy Mode default using GPU Pods (zero S3, no IVIai-hosted backend, videos of any size, full SSE Live Preview, no cold starts) paired with strict financial guardrails: inactivity auto-stop + sliding server-side `stopAt` fail-safe + System Tray quit prompt when a GPU Pod is running.
    - **Option B — Zero-Knowledge Ephemeral Relay:** Minimal IVIai-hosted Cloudflare Worker + R2 (`$0` egress, 1h lifecycle) issuing short-lived presigned PUT/GET URLs with per-job client/worker AES-GCM encryption so IVIai never sees user media — unlocking zero-S3 Serverless for large videos.
    - **Option C — Image-Only Serverless + Contextual Video Switch:** Serverless without S3 for images (< 10 MB inline) + contextual warning and 1-click switch to Pod or S3 setup for videos.
    - *(Ruled out for interactive Serverless outputs: spinning up a temporary CPU Pod via SSH/SFTP per output due to 30–90s boot latency and extra cost.)*
  - **Easy Mode UX & Zero-Infra Entry:**
    - Add an Easy Mode / One-Click Cloud Setup wizard oriented by creative goal (*Images*, *Video with Audio*, *All-in-One*) or workflow-driven provisioning (*"Prepare models for this workflow"* built on `POST /workflows/{id}/preflight` + volume profile tags) that auto-selects the best datacenter (high GPU stock + CPU populate availability + S3 support for future upgrade), auto-sizes the volume, shows transparent human-readable cost estimates, and provisions end-to-end.
    - Surface existing RunPod Public Endpoints (`public_endpoint: true`) and Comfy Cloud as an immediate *"Zero-Infra / Try in 10 seconds"* option with zero monthly Network Volume fees.
  - **Open Decisions Pending User Input:**
    1. Default lay-user execution mode: **Pod-First with Auto-Sleep (Option A)** vs **Serverless from Day 1**?
    2. Infrastructure posture: strictly local-only/decentralized vs accepting a minimal IVIai-hosted **Zero-Knowledge R2 Relay (Option B)**?
- **Acceptance Criteria:**
  - [ ] Resolve the 2 open product/architecture decisions above and record confirmed choices in `docs/DECISIONS.md`.
  - [ ] Implement Easy Mode / One-Click Cloud Setup wizard (creative-goal & workflow-driven provisioning) with automatic datacenter scoring, volume sizing, transparent cost estimates, and preserved Advanced mode in RunPod Control Center.
  - [ ] Implement Pod-First financial guardrails (inactivity auto-stop, sliding server-side `stopAt` fail-safe, System Tray quit prompt when a GPU Pod is running) and/or chosen Serverless S3-bypass strategy.
  - [ ] Surface RunPod Public Endpoints (`public_endpoint: true`) and Comfy Cloud as a *"Zero-Infra / Try in 10 seconds"* option without Network Volume commitments.

### [P1] RunPod Serverless with Global Volumes, Option-A Worker Shutdown & Cloudflare R2 Offload
- **Type:** Feature
- **Status:** Open
- **Full Plan:** [`docs/RUNPOD_SERVERLESS_GLOBAL_VOLUME_PLAN.md`](RUNPOD_SERVERLESS_GLOBAL_VOLUME_PLAN.md)
- **Context:** Enable region-independent RunPod Serverless execution using **Global Volumes** (100 GB free tier), **`idleTimeout = 120s`** with a Serverless-only **Shut Down Worker (Option A)** control in ForgeHub, and **Cloudflare R2** (\$0/month free tier, free egress) for >10 MB outputs — while keeping full backward compatibility with classic **RunPod Network Volumes (RunPod S3)** and **RunPod Pods**.
- **Acceptance Criteria:**
  - [ ] **Phase 1 (`runpod-forgehub`):** Unified `VOLUME_READ_ONLY=true` + `COMFYUI_DIR=/opt/comfyui-baked` + `/tmp/comfy.log` + `/tmp/pod_outputs` across Serverless and GPU Pods (CPU Pod handles `update-models.sh`); Cloudflare R2 `boto3` (`s3v4`, `region="auto"`, `when_required` checksums) compatibility in `handler.py`; `pytest` green.
  - [ ] **Phase 2 (`ForgeHub` Backend):** Detect `storageType` (`network_volume` vs `global_volume`), separate `external_s3_*` (Cloudflare R2) from `runpod_s3_*`, enforce Global Volume R2 gate with `GLOBAL_VOLUME_R2_REQUIRED` (`422`) + `allow_env_s3_override` option, implement Serverless-only `/runpod/endpoint-health`, Option-A `/runpod/endpoint-sleep` (`workers.max = 0` when idle, `idleTimeout = 1` when busy), persisted `serverless_sleep_state`, and automatic wake/restore before `POST /run`; `pytest` green.
  - [ ] **Phase 3 (`ForgeHub` Frontend):** External S3 / Cloudflare R2 settings + connection test + override toggle in `SettingsDialog.tsx`, Serverless-only worker status & Shut Down button in `EndpointSwitcher.tsx` (hidden for Pods; never clobbers RunPod S3 on Global Volume switch), override confirmation modal listing required `S3_*` env vars, 4-locale `i18n.ts`; `npm.cmd run build` clean.
  - [ ] **Phase 4 (Live E2E):** Verify classic Network Volume S3, GPU Pod with Global Volume, Global Volume R2 gate + override, >10 MB video download via R2, and Option-A idle/busy shutdown + auto-wake on live RunPod.

### [P1] Manual Verification of Recent Studio v2 Features
- **Type:** Improvement
- **Status:** Open
- **Context:** Two recently implemented `feat/workflow-studio` features were marked for manual E2E verification in `Workflow-Studio-Tests.md`:
  1. Multi-target dynamic images (`targets`, e.g., `max: 10` on `Qwen 2.1 Edit 2`) — single `images` parameter binding and partial-slot submission on Comfy Cloud and RunPod `media_only`.
  2. Studio Undo/Redo (`Ctrl+Z` / `Ctrl+Shift+Z` / `Ctrl+Y`) and `localStorage` crash/refresh recovery banner (`forgehub.studioRecovery.<id>`).
- **Acceptance Criteria:**
  - [ ] Verify submitting 1, N, and `max` images through a single multi-target `images` parameter on Comfy Cloud without leaking template defaults.
  - [ ] Verify Undo/Redo across parameter edits/reorders and confirm the recovery banner restores/clears drafts properly after a forced refresh.

### [P1] Output Viewer Stale Thumbnail Cache After Delete & Regenerate
- **Type:** Bug
- **Status:** Open
- **Context:** Reported during Workflow Studio testing: after physically deleting a media file (image/video) in the Output viewer and generating a new output, the Output viewer displays the deleted image's thumbnail until a hard browser refresh (`Ctrl+F5`). Likely caused by filename reuse combined with browser caching without cache-busting query params.
- **Acceptance Criteria:**
  - [ ] Identify where output URLs/thumbnails are served and cached (`forgehub_backend/files.py` / `forgehub-app/src/components/OutputThumb.tsx` or gallery).
  - [ ] Ensure deleted-then-regenerated outputs immediately display the new thumbnail without requiring `Ctrl+F5`.

### [P1] RunPod Live Preview & Mid-Flight Download (`MiniMaxH3 I2VA` / `T2I` + Provider-Agnostic Base)
- **Type:** Feature
- **Status:** Completed (generalized & delivered via `RUNPOD_CONTROL_PHASE2_PLAN.md` + `RUNPOD_CONTROL_PHASE3_PLAN.md`)
- **Context:** Generalized to all V2 workflows via non-destructive in-memory `ModelPreviewOverrideKJ` injection (all samplers, `preview_frames=240`, auto-wired `audio_vae` & LTX `taeltx2_3`, real-time `preview_fps`), `--preview-method taesd` fallback, 512 KB hybrid inline/offload cutoff, provider-agnostic `JobLivePreview`, inline preview in `JobsHistoryView` + `LivePreviewModal` with timestamp persistence, mid-flight download, early abort (`/interrupt`), per-generation toggle in `RecipeForm`, and declarative Studio config.
- **Acceptance Criteria:**
  - [x] **Phase A (`runpod-forgehub`):** Unit tests pass for WS progress, `ModelPreviewOverrideKJ` non-destructive multi-sampler injection + fallback, 512 KB hybrid cutoff, magic-byte validation, and Pod SSE `/events/{id}`.
  - [x] **Phase C (`ForgeHub` Backend):** In-memory `JobProgress`, `GET /jobs/{id}/preview?download=1`, `data/storage/previews/` atomic write + stale-extension cleanup & Storage Cleanup accounting, and `detect_live_preview_candidates`.
  - [x] **Phase D (`forgehub-app/` & Live E2E):** Inline & modal live preview (`JobsHistoryView.tsx`, `LivePreviewModal.tsx`, `ActiveJobsBar.tsx`), Live Preview config UI in `WorkflowStudioView.tsx`, per-generation toggle in `RecipeForm.tsx`, and verified live E2E on RunPod with full-duration video preview and early cancellation.

### [P2] RunPod Billing Explorer — Prepaid Credit Top-Up Events
- **Type:** Feature
- **Status:** Blocked / Deferred (awaiting RunPod API support)
- **Context:** Display prepaid credit top-up/deposit events highlighted in green inline with daily spend rows in the RunPod Control Center *Billing explorer*. Currently blocked because RunPod's public REST v2 (`/v2/billing`, `/v2/billing/balance`) and legacy GraphQL APIs do not expose Stripe/payment deposit transactions. Only implement if/when RunPod exposes credit/deposit transaction history via public API.

### [P2] AI-Powered Image Cataloging & Image-to-Prompt Reverse Engineering (`Qwen3.8-27B` / Multimodal LLM)
- **Type:** Feature
- **Status:** Open
- **Context:** ForgeHub's Outputs Library already persists manual `tags`, `notes`, and `collections` (`MediaAnnotationsCard.tsx`, `PATCH /outputs/{filename}/annotations`, `POST /library/batch-annotations`), and `CHAT_PROXY.complete_llm(..., images=[...])` already supports multimodal OpenAI-compatible VLMs (including `<think>` stripping in `prompt_enhancer.py`). However, there is no automated AI auto-tagging/captioning flow for library assets, and `ChatDrawer.tsx` currently sends chat requests without image attachments.
- **Acceptance Criteria:**
  - [ ] Add `POST /library/auto-annotate` (single + batch) calling `CHAT_PROXY.complete_llm(..., images=[...])` with a strict JSON schema (`tags`, `notes`, `suggested_prompt`) and persisting results via `JobStore.update_media_annotations` / `batch_update_media_annotations`.
  - [ ] Add an "Analyze with AI" trigger in `MediaAnnotationsCard.tsx` and `BatchAnnotationsPanel.tsx`.
  - [ ] Add optional image attachment support to `ChatDrawer.tsx` so users can reverse-engineer reference images into workflow-ready prompts directly in Prompt Assist.

### [P2] Visual Diff on Comfy.org Workflow Sync
- **Type:** Feature
- **Status:** Open
- **Context:** `POST /comfy-cloud/workflows/{workflow_id}/sync` returns preserved parameters, updated options, orphaned parameters, and newly recommended widgets, but the Studio UI lacks a side-by-side visual diff.
- **Acceptance Criteria:**
  - [ ] Display preserved, updated, orphaned, and newly recommended parameters side-by-side in Studio with one-click checkboxes to add new parameters.

### [P2] Real-Time Progress via Comfy Cloud SSE (`/api/v2/jobs/{id}/events`)
- **Type:** Feature
- **Status:** Completed (delivered via `RUNPOD_CONTROL_PHASE3_PLAN.md` Phase 3C)
- **Context:** Comfy Cloud monitoring consumes `GET /api/v2/jobs/{id}/events` SSE via `ComfyCloudClient.stream_job_events` and `JobExecutor._listen_comfy_cloud_sse`, feeding the shared provider-agnostic `JobProgress` / `JobLivePreview` HUD.
- **Acceptance Criteria:**
  - [x] Consume `/api/v2/jobs/{id}/events` and surface step/node progress using the provider-agnostic `JobLivePreview` contract and UI (`tests/test_comfy_cloud_sse.py`).

### [P2] Multi-Output Extraction & Studio Output Mapping
- **Type:** Feature
- **Status:** Open
- **Context:** Users may want to recover and display multiple heterogeneous outputs (audio, video, image, and text) from a single workflow rather than a single output type.
- **Acceptance Criteria:**
  - [ ] Audit how multiple outputs are currently collected in `executor.py` and rendered in the gallery/lightbox.
  - [ ] Design and implement configurable output mapping in Workflow Studio `.meta.json` if needed.

### [P2] Random Seed Convention UX (`0` vs `-1` / Negative Integer Input)
- **Type:** Improvement
- **Status:** Open
- **Context:** Currently `-1` means random seed, which can conflict with numeric UI inputs or user expectations if negative integers are restricted.
- **Acceptance Criteria:**
  - [ ] Evaluate switching the random seed sentinel from `-1` to `0` or ensuring integer inputs in `RecipeForm.tsx` / `WorkflowStudioView.tsx` cleanly support negative values.

### [P3] ComfyUI V3 Dynamic Slot / Autogrow Controls (`COMFY_DYNAMICSLOT_V3` / `COMFY_AUTOGROW_V3`)
- **Type:** Improvement
- **Status:** Open
- **Context:** Variable-length list inputs on ComfyUI V3 autogrow nodes do not yet have dedicated visual controls in `.meta.json` / `RecipeForm.tsx`.
- **Acceptance Criteria:**
  - [ ] Support inspecting and rendering variable-length `COMFY_DYNAMICSLOT_V3` / `COMFY_AUTOGROW_V3` inputs in Studio and `RecipeForm`.

### [P2] Display Available Comfy.org Credits & RunPod Dollar Balance
- **Type:** Feature
- **Status:** Completed
- **Context:** Surface the user's remaining account balance directly in ForgeHub (Comfy.org credits when Comfy Cloud is configured, and RunPod USD balance when the RunPod API key is configured) so users can monitor remaining funds before launching large batches.
- **Acceptance Criteria:**
  - [x] Fetch and display available Comfy.org credits and RunPod USD balance in the UI (in the global bottom Status Bar via `AccountBalancesBar.tsx` and `GET /balances`) with graceful handling when keys are unset or endpoints are unreachable.

### [P3] Export / Import Shareable Workflow Bundle (`.zip`)
- **Type:** Feature
- **Status:** Open
- **Context:** Allow sharing custom workflows cleanly across ForgeHub installations.
- **Acceptance Criteria:**
  - [ ] Export `<workflow>.json` + `<workflow>.meta.json` + referenced wildcards into a `.zip` bundle and support importing it in Studio.

### [P3] Starter Templates in Workflow Studio
- **Type:** Feature
- **Status:** Open
- **Context:** Speed up creating new workflows from scratch in Workflow Studio.
- **Acceptance Criteria:**
  - [ ] Add a *"New from template"* action (T2I, I2I, T2V) pre-populated with standard sections and keys.

### [P3] Extract Workflow Notes (`Note` / `MarkdownNote`)
- **Type:** Feature
- **Status:** Open
- **Context:** `Note` and `MarkdownNote` UI nodes are currently skipped in `_SKIP_UI_NODE_TYPES` during UI-to-API conversion (`workflow_inspector.py`).
- **Acceptance Criteria:**
  - [ ] Extract `widgets_values[0]` from `Note` / `MarkdownNote` nodes during inspection, store them in `.meta.json` (e.g., `notes`), and display them in the job submission UI.

### [P3] RunPod Network Volume Provisioning & Self-Configuring Image Helper
- **Type:** Feature
- **Status:** Open
- **Context:** Provide a ForgeHub UI/script generator to prepare a shared RunPod Network Volume (models, custom nodes, config) so a single unified RunPod image can auto-configure itself from that manifest.
- **Acceptance Criteria:**
  - [ ] Design storage location and UI flow for generating Network Volume provisioning scripts/configs from ForgeHub.

### [P2] Extend Prompt Translator Beyond `primary_prompt`
- **Type:** Feature
- **Status:** Open
- **Context:** `PromptTranslatorView.tsx` currently targets `primary_prompt` as the initial scope. Once the workflow is refined, extend it to support `negative_prompt` and `DirectorStoryboardEditor` scene prompts.
- **Acceptance Criteria:**
  - [ ] Allow targeting `negative_prompt` or individual storyboard scenes from `PromptTranslatorView`.

---

## Completed (Recent)

- **Zero-Trust Per-Pod `POD_API_KEY` Isolation & Strict RunPod Credential Boundary (Phases 1 & 2, `ADR-052`):** Implemented `forgehub_backend/runpod_auth.py` (`get_runpod_api_key`, `is_runpod_platform_url` strict `api.runpod.io`/`api.runpod.ai` boundary, `iviai_pod_*` per-Pod token generation, atomic `default_data_dir/pod_tokens.json` persistence, and multi-PC auto-discovery with 401 refresh retry and zero `RUNPOD_API_KEY` fallback across `runpod_client.py`, `executor.py`, `main.py`, and `chat_proxy.py`), paired with `iviai-server` container hardening (`pod_server.py` removing `RUNPOD_API_KEY` fallback; `handler.py` stripping `POD_API_KEY`/`RUNPOD_API_KEY`/`S3_*` from ComfyUI subprocesses and redacting `iviai_pod_*` tokens).

- **RunPod Control Center, Live Telemetry & Generic Live Preview (Phases 1, 2A/2B & 3A/3B/3C):** Completed all three plans ([`RUNPOD_CONTROL_PHASE1_PLAN.md`](RUNPOD_CONTROL_PHASE1_PLAN.md), [`RUNPOD_CONTROL_PHASE2_PLAN.md`](RUNPOD_CONTROL_PHASE2_PLAN.md), [`RUNPOD_CONTROL_PHASE3_PLAN.md`](RUNPOD_CONTROL_PHASE3_PLAN.md)): free Serverless Platform Health, Pod lifecycle (`start`/`stop`/`restart`, `stopAt`, `terminate` with double confirmation) and real GPU `/interrupt`; ComfyUI `/ws` live node/step telemetry + `/system_stats` VRAM pill + autonomy hours estimate; generic multi-frame real-time Live Preview (`ModelPreviewOverrideKJ` + `audio_vae` + `taeltx2_3`, 512 KB hybrid cutoff, inline `JobsHistoryView` player with timestamp persistence, per-generation toggle in `RecipeForm`, Studio config); `POST /free`, redacted `/logs` & `/logs/stream` SSE, proactive preflight, `RunpodControlCenterView` (`Alt+R`) with Pod/Serverless/Volume provisioning and `update-models.sh` (`VOLUME_READ_ONLY` guard); and provider-agnostic Comfy Cloud SSE.

- **Paginated Job History, Date Timeline & Text Copy UX:** Extended `GET /jobs` (`limit`, `offset`, `has_more`, `date_from`, `date_to`, `provider`, `sort`) and added `GET /jobs/timeline`; wired `paginationMode` (`continuous` / `paged`) and `pageSize` into `JobsHistoryView` and `JobsHistoryDrawer`, added `DateTimelineBar` period jumping in `JobsHistoryView`, and added top-right `Copy`/`Copied` buttons on all job history text boxes.

- **Left Activity Bar (`Ctrl+1..9`), Unified 3-Pane Job History & Centered Execution Bar:** Reordered the 52px Left Activity Bar to `Ctrl+1..9` (`Workflows`, `Outputs`, `Job History`, `Prompt Assist`, `Video Editor` at top; `Wildcard Manager`, `Workflow Studio`, `Hide/Show Outputs`, `Settings` at bottom), added a full-window 3-pane `JobsHistoryView` (left list/filters with `↑`/`↓` navigation, center media/error preview + filmstrip, right generation parameters inspector) paired with a non-blocking compact `JobsHistoryDrawer` (`Maximize2`/`Minimize2` toggle), centered the Workflows header execution controls (`Reset Defaults`, batch stepper, `Execute`), and added `Ctrl+Alt+Enter` and `Ctrl+Alt++/-` shortcuts.

- **Workflow Studio & Comfy Cloud (`cloud.comfy.org`) Integration:** Comfy Cloud v1/v2 client, `ui_to_api` with nested Subgraphs/`Reroute`/`COMFY_DYNAMICCOMBO_V3`/selective `Primitive*`, full 3-pane Studio UI, validation engine + auto-fix, `Seed (-1 = random)`, `Prompt Assist`, and authenticated output downloads.
- **Schema v2 (`key` / `role` / `target` / `widget`) & RunPod `patch_mode: "media_only"`:** Semantic roles (`param_roles.py` / `paramRoles.ts`), read-only `target` in Studio, automatic v1→v2 migration, and `media_only` execution on `runpod-minimax-h3`.
- **Partner Nodes (`extra_data.api_key_comfy_org`) & Target-Directed Media Patching:** Two-level opt-in, in-memory-only key injection, `api_node` validator hint, `media_slots`/`media_bindings` routing (including audio & subgraph IDs).
- **Ordered Multi-Target Dynamic Images (`targets`), Empty/Orphan `LoadImage` Pruning & Remote Cleanup:** Single-field `1..N` image binding, per-job `_prune_nodes()`, and best-effort `DELETE /api/v2/assets/{id}` after confirmed local write.
- **Phase A: V1 → V2 Transpiler, Declarative V2 Primitives & Sibling `runpod-forgehub` Worker:** `workflow_v1_transpiler.py` (15/17 official ComfyUI workflows V2-pure, 2 Director workflows flagged for Phase B), declarative V2 transforms, `RunPodClient.get_object_info()`, Studio V2 mode badges & UI binding for `target: "job"`, and sibling `runpod-forgehub` V2-only repo.
- **Phase B: Director Timeline Compiler & Visual Storyboard Editor:** `director_compiler.py` + `director_config` compiling `MiniMaxH3DirectorCS` and `LTXDirector` timelines into V2-pure `prompt_graph` payloads (17/17 official ComfyUI workflows now V2-pure with 0 errors/warnings), plus `DirectorStoryboardEditor.tsx` with Visual/Raw toggle in `RecipeForm`.
- **Studio UX & Editing Safety:** 3-pane synchronized selection/auto-scroll, `useLayoutEffect` card anchoring, DnD insertion indicators, snapshot `isDirty`, `Revert`, 3-option leave guard, 30-step Undo/Redo, and `localStorage` crash recovery.
- **Sidebar V1/V2 Filtering, Ephemeral V1→V2 Execution & Upstream V1 Importer:** `All | V2 | V1` segmented filter, `Hide V1 migrated to V2` toggle, `PE`/`Comfy`/`V2`/`V1` badges, compact favorites star toggle next to search, TTL-cached `/runpod/endpoint-capabilities` + in-memory V1→V2 transpilation on `v2_only` workers, and `UpstreamV1ImportModal.tsx` with structured graph/meta diffing and V2 customization merge.

### [P2] Evaluate Upstream `LoraPanel` + Civitai API Key Integration
- **Type:** Feature
- **Status:** Open
- **Context:** Upstream `huchukato/ForgeHub` (`04cd8e0`, `23320a1`, `v0.3.3`–`v0.4.1`) added `LoraPanel.tsx` (list/browse/download/delete LoRAs with per-LoRA weight and worker-side graph injection) plus Civitai API key support in Settings.
- **Acceptance Criteria:**
  - [ ] Evaluate compatibility with `runpod-forgehub` worker-side graph injection and Workflow Studio V2 `media_only` patching.
  - [ ] Align with the RunPod Control / Global Volumes roadmap before porting.

### [P3] Evaluate Optional Layered Image Editor (Without Mandatory `rembg`)
- **Type:** Feature
- **Status:** Open
- **Context:** Upstream `v0.4.0` (`cb0d855`) introduced a ~3,350-line layered Image Editor (`imageEditor/`). Deferred to avoid `rembg`/`onnxruntime` PyInstaller bloat, `qwen21-turbo` hardcoding, and `BUSL-1.1` surface while focusing on RunPod Control.
- **Acceptance Criteria:**
  - [ ] If adopted later, make `rembg` optional (or route background removal to a RunPod workflow), wire `onGenerate` to Workflow Studio V2 workflows, and index `/outputs/save` into the Media Library FTS5 database.

### [P2] Workflow Markdown Docs Phase 3: ChatDrawer Context Injection & Studio Markdown Editor
- **Type:** Feature
- **Status:** Open
- **Context:** Phases 1 and 2 of Workflow Markdown Docs (`WorkflowDocDrawer.tsx`, `GET /workflows/{id}/doc`, `prompt` and `forgehub-preset` interactive blocks) are implemented. Two follow-up capabilities remain:
  1. Injecting the active workflow's `.md` guide into `ChatDrawer` system context so Prompt Assist automatically respects workflow-specific rules (e.g., FL2VA transition prompting vs R2VA `<Picture 1..3>`).
  2. Adding `PUT /workflows/{workflow_id}/doc` and a Markdown editor/live-preview tab in `WorkflowStudioView.tsx` for custom workflows.
- **Acceptance Criteria:**
  - [ ] Pass resolved workflow Markdown doc into `ChatDrawer` / `/chat` prompt context when available.
  - [ ] Add `PUT /workflows/{workflow_id}/doc` (restricted to custom workflows) and an editor/preview tab in `WorkflowStudioView.tsx`.

### [P2] MSIX Packaging & Microsoft Store Submission (`docs/MSIX_STORE_PLAN.md`)
- **Type:** Feature
- **Status:** Open
- **Full Plan:** [`docs/MSIX_STORE_PLAN.md`](MSIX_STORE_PLAN.md)
- **Context:** Legal notice UI (`SettingsDialog.tsx` `about` tab, Status Bar badge, `OnboardingWizard.tsx` footer) and TopMost `IFileOpenDialog` are complete. Remaining work covers Store-compliant build flags (`IVIAI_STORE_BUILD=1`: no runtime FFmpeg download, no GitHub self-updater), `packaging/msix/` (`AppxManifest.xml` with `runFullTrust` + Store PNG `Assets/`), `-Target msix` in `iviai-studio-build.ps1`, local WACK (`appcert.exe`) validation, and Partner Center submission (free app, BSL 1.1 custom license terms).
- **Acceptance Criteria:**
  - [ ] Implement `IVIAI_STORE_BUILD=1` behavior (bundled FFmpeg or disabled auto-download, hidden GitHub update check) and copy `LICENSE`/`NOTICE` into MSIX staging.
  - [ ] Create `packaging/msix/AppxManifest.xml` and generate required PNG `Assets/` from the app icon.
  - [ ] Add `-Target msix` (`--onedir` + `makeappx.exe` + optional `-SelfSign`) to `iviai-studio-build.ps1`.
  - [ ] Validate local `.msix` install + WACK (`appcert.exe`) and submit to Microsoft Partner Center.

### [P2] Migrate GitHub Actions Release Workflow to Standalone PyInstaller Packaging (`.github/workflows/release.yml`)
- **Type:** Improvement
- **Status:** Open
- **Context:** Local Windows packaging (`iviai-studio-build.ps1`) now builds a standalone `28.6 MB` browser + System Tray portable executable (without Electron, `numpy`, or `imageio-ffmpeg`), with optional `-Clean`, `-SkipFrontend`, `-Target portable|dir`, and automatic termination of running instances. `.github/workflows/release.yml` still runs the legacy Electron build matrix.
- **Acceptance Criteria:**
  - [ ] Update `.github/workflows/release.yml` to build standalone browser + System Tray executables across Windows, macOS, and Linux (or expose both standalone and legacy targets if needed).
  - [ ] Verify artifact naming and release upload step match `desktop_native.check_for_updates()` asset matching.

### [P3] Optional Windows `--onedir` Installer (NSIS / Inno Setup)
- **Type:** Improvement
- **Status:** Open
- **Context:** The portable `--onefile` `IVIai-Studio.exe` extracts its bundle to `%TEMP%\_MEI*` on every launch, which adds cold-start latency (mitigated visually by the PyInstaller `--splash` screen). Providing an optional Windows installer built from `--target dir` (`--onedir`) would eliminate extraction overhead for installed users while keeping the portable `.exe`.
- **Acceptance Criteria:**
  - [ ] Add an optional installer packaging step (NSIS or Inno Setup) consuming `forgehub-app/release/IVIai-Studio/` (`--target dir`).
  - [ ] Keep `IVIai-Studio.exe` (`--target portable`) as the zero-install portable distribution.
