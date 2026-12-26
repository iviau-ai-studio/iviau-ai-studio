# Technical Architecture

## System Overview & Tech Stack

- **Backend:** Python, FastAPI, `aiohttp` (async HTTP client for Comfy Cloud & RunPod), `pytest`.
- **Frontend:** React, TypeScript (`tsc --noEmit` with `noUnusedLocals`), Vite, Electron (`forgehub-app/`).
- **Storage & State:** SQLite (`data/storage/jobs.db`, WAL mode) for jobs/batches; local filesystem (`workflows/`, `data/storage/custom_workflows/`, `data/storage/cache/`); `localStorage` for Studio crash-recovery drafts.

## Architecture Diagram

```mermaid
flowchart LR
    UI["WorkflowStudioView.tsx + RecipeForm.tsx"] --> API["api.ts (HTTP/JSON)"]
    API --> Main["main.py (FastAPI)"]
    Main --> Insp["workflow_inspector.py\n(ui_to_api / inspect / merge / validate)"]
    Main --> Cat["workflow_catalog.py\n(official / custom runpod / comfy-cloud)"]
    Main --> Exec["executor.py\n(_apply_parameters / _bypass_nodes / _prune_nodes)"]
    Exec --> CC["comfy_cloud_client.py\n(v1 userdata/object_info + v2 assets/jobs)"]
    CC --> Cloud["https://cloud.comfy.org"]
    Exec --> RP["RunPod Client / Serverless & Pods"]
```

## Core Components & Modules

### Backend (`forgehub_backend/`)
- **`comfy_cloud_client.py`**: Async HTTP client for Comfy v1 (`/api/user`, `/api/userdata`, `/api/object_info`) and v2 (`/api/v2/assets`, `/api/v2/jobs`, `delete_asset()`).
- **`param_roles.py`**: Schema v2 semantic roles (`VALID_ROLES`), `effective_role()` with v1 legacy fallback, `node_addresses()` / `collect_media_params_multi()` (ordered `targets`), idempotent `migrate_meta_dict_to_v2()`, and `runpod_media_only_plan()`.
- **`workflow_inspector.py`**: `ui_to_api()` / `_ui_to_api_with_promoted()` (subgraph flattening, promoted widget tracking, `COMFY_DYNAMICCOMBO_V3`, selective `Primitive*` synthesis), `_analyze_image_loaders()` (semantic multi-`LoadImage` auto-grouping & orphan detection), `inspect_workflow()` (emits v2), `merge_meta_on_update()`, `validate_workflow_meta()` (role-aware & multi-target).
- **`workflow_catalog.py`**: Discovers official `workflows/`, `storage/custom_workflows/runpod/`, and `storage/custom_workflows/comfy-cloud/`. Blocks editing/deleting official RunPod workflows (`403`). Auto-migrates custom workflows to `schema_version: 2` on load/save. Resolves sidecar `.md` / `doc_file` workflow guides (`resolve_workflow_doc_path` with language fallback and path-traversal guard, `get_workflow_doc`) and sets derived `meta.has_doc`.
- **`executor.py`**: Dispatches jobs to `comfy_cloud` or `runpod` (with `patch_mode: "media_only"` for graph-resolved custom v2), prunes unfed & orphaned media loaders (`_prune_nodes`, `_connected_node_ids`), uploads input media (`_upload_and_patch_comfy_cloud_media` + `core/ASSET`), patches graph parameters (`_apply_parameters`), bypasses nodes (`_bypass_nodes`), polls status (`_normalize_comfy_cloud_status` with v2 timestamp parsing + polling-transition fallback, `_extract_timing_ms` preserving `0ms`), tracks `batch_wait_ms`, downloads outputs with auth headers, and performs best-effort remote asset cleanup after confirmed download.
- **`main.py`**: HTTP routes (`/comfy-cloud/*`, `/workflows/inspect`, `/workflows/validate`, `/workflows/custom*`, `/workflows/{id}/clone`, `GET /workflows/{id}/doc`), role-driven `_split_parameters()`, `Prompt Assist`, multi-`random_seed` (`-1`), multi-target `media_bindings` + `unfed_media_nodes`, `remote_media_cleanup` resolution, and `patch_mode: "media_only"` in `_submit_single_job()`.
- **`models.py`**: `WorkflowParameter` (`role`, `targets`), `WorkflowMeta` (`schema_version`, `provider`, `comfy_cloud_url`, `remote_source_path`, `base_workflow_id`, `is_custom`, `send_comfy_org_key`, `remote_media_cleanup`, `doc_file`, `has_doc`), `WorkflowDocResponse`, `OutputFile` / `JobOutput` (`remote_deleted`), `JobRecord` (`provider`, `batch_wait_ms`, `delay_ms`, `execution_ms`, `download_ms`, `elapsed_ms`), `BatchRecord` (`provider`), `ExecuteRequest` (`audio`, `media_slots`).
- **`config.py`**: `SETTINGS.comfy_cloud_api_key`, `SETTINGS.comfy_cloud_base_url`, `SETTINGS.comfy_cloud_send_partner_key`, `SETTINGS.comfy_cloud_remote_cleanup`, `custom_runpod_workflows_dir`, `custom_comfy_cloud_workflows_dir`.
- **`runpod_auth.py`**: Centralized RunPod credential lookup (`get_runpod_api_key`), strict RunPod platform host boundary (`is_runpod_platform_url` allowing `api.runpod.io` and `api.runpod.ai` only), 256-bit per-Pod bearer token generation (`generate_pod_token` emitting `iviai_pod_*`), machine-local `PodTokenStore` persisted atomically to `SETTINGS.default_data_dir / "pod_tokens.json"` (`0600` on Unix, outside shared `storage_dir`), and multi-PC auto-discovery (`ingest_pods_env`, `resolve_pod_token` with 60s negative-lookup cache and zero fallback to `RUNPOD_API_KEY`).
- **`job_store.py`**: SQLite persistence of `provider` on jobs/batches, `batch_wait_ms` and timing columns (`delay_ms`, `execution_ms`, `download_ms`, `elapsed_ms`) with idempotent historical normalization (`timing_breakdown_migrated_v1`), paginated/filtered `list_jobs()` (`date_from`, `date_to`, `provider`, `sort`), `get_jobs_timeline()` (sharing `_build_timeline_from_day_rows()` with `get_media_timeline()`), plus `_remote_cleanup` and `_remote_input_asset_ids` in `jobs.inputs_json`.
- **`files.py`**: Authenticated output file downloads (`headers` passed to `aiohttp`), media metadata probing, and FFmpeg/FFprobe resolution delegated to `ffmpeg_manager`.
- **`ffmpeg_manager.py`**: On-demand FFmpeg/FFprobe locator & downloader (`get_ffmpeg_exe`, `get_ffprobe_exe`) resolving `IVIAI_FFMPEG_BIN`/`FORGEHUB_FFMPEG_BIN` → system `PATH` & common paths → `SETTINGS.default_data_dir / "bin"` → optional dev `imageio_ffmpeg` → gzipped static download from `eugeneware/ffmpeg-static` (`b6.1.1`) with thread lock, `certifi` SSL context, atomic replace, and 5-minute failure cooldown (`IVIAI_FFMPEG_AUTO_DOWNLOAD`).
- **`desktop_native.py`**: Loopback-only (`require_local_request` with `Origin` validation) native OS helpers (`GET /system/update-check`, `POST /system/select-directory` via WinForms/PowerShell, `osascript`, or `zenity`/`kdialog` without `tkinter`, and `POST /system/open-path`).
- **`launcher.py` & `packaging/backend_entry.py`**: Standalone executable launcher serving the built frontend directly from local FastAPI/Uvicorn, with single-instance detection, configurable browser launch (`default`, Chromium `--app={url}`, custom executable + CLI args with `{url}` placeholder, or `none`), `--noconsole` log redirection, loopback CORS defaults when frozen, and a `pystray` system tray lifecycle manager.
- **`wildcards.py`**: Wildcard loader and quantifier/option-group expander (`WildcardLoader`) powered by Python stdlib `random.Random` (no `numpy` dependency).

### Frontend (`forgehub-app/src/`)
- **`components/studio/WorkflowStudioView.tsx`**: 3-column Studio UI (v2 only): Sources (`Custom`, `Clone RunPod`, `Comfy.org`, `Import JSON`), Form & Parameters (`.meta`) editor + Visual/JSON toggle + Validation/Auto-fix + explicit `role` selector + read-only `target` & ordered `targets` multi-image editor + 3-pane synchronized selection/auto-scroll + `useLayoutEffect` ↑/↓ card anchoring + before/after DnD insertion bar + snapshot `isDirty` / `Revert` / 3-option leave guard / Undo-Redo / `localStorage` recovery banner, and Live `<RecipeForm />` Preview.
- **`paramRoles.ts`**: Client-side mirror of `param_roles.py` (`effectiveRole`, `firstWithRole`, `nodeAddresses`, `primaryPromptKey`, `migrateParamsToV2`).
- **`components/RecipeForm.tsx`**: Dynamic form renderer driven by `widget` + `role` (`aspect_ratio`, `searchable_select`, `wildcard_textarea`, `toggle`, `chips`, `textarea`, `splits`, `parent` visibility, `wildcard_prefix`, `enhancer_toggle` 3-mode selector), optional Studio selection/scroll props (`selectedParamKey`, `onSelectParam`, `scrollToParam`), `#1..#N` multi-image slot badges, dual **Disk | Outputs** tile on `images` (plus **Outputs** button on `video`/`audio`), `DirectorStoryboardEditor` keyframe picker wiring, and multi-image drag-and-drop reordering with a `before`/`after` vertical insertion bar (isolated from OS file drops via `application/x-forgehub-slot-reorder`).
- **`utils/mediaInputTargets.ts` & `components/InputTargetMenu.tsx`**: Shared multi-slot target types (`MediaInputTarget`, `OutputPickerTarget`, `UseAsInputTargetOverride`) and a Portal-rendered target selector (`createPortal` to `document.body` with viewport clamping) to prevent `overflow-hidden` card clipping in Outputs views.
- **`OutputsGallery.tsx`, `OutputLightbox.tsx`, `OutputsLibraryView.tsx`, `MediaContextMenu.tsx`**: Support *Picking Mode* (banner, direct image selection, video-to-Lightbox frame capture, and `skipContinueModal` continuous quick-add) as well as *Push* multi-slot routing via `InputTargetMenu`.
- **`App.tsx`**: Integrates `"studio"` mode, `studioModeGuardRef` intercepting global `Ctrl+1..3` shortcuts when Studio has unsaved changes, refreshes catalog after Studio saves, merges missing defaults on active workflow updates without wiping user edits, and manages `mediaInputTargets`, `outputPickerTarget`, `continuePickModal`, and `useAsInput(file, remoteUrl?, targetOverride?)`.
- **`api.ts`**: TypeScript interfaces (`WorkflowParam` incl. `targets`, `InspectedWidget` incl. `connected`/`consumer_hint`, `Workflow`, `InspectWorkflowResult`, `WorkflowValidationResult`, etc.) and client methods (`validateWorkflow`, `syncComfyCloudWorkflow`, etc.).
- **`components/SettingsDialog.tsx`**: Comfy Cloud API Key / URL, Partner Nodes opt-in (`comfy_cloud_send_partner_key`), remote cleanup policy (`comfy_cloud_remote_cleanup`), connection test, and a dedicated **RunPod Control Center** (`runpod_control`) tab for Pod/Volume/Serverless defaults (`runpod_default_container_disk_gb`, `minCuda`, datacenter combo, `MODEL_PROFILES`, Serverless scaling/timeouts/FlashBoot, `runpod_low_balance_warn_days`), download acceleration tokens, and Docker Registry Auth.
- **`components/ModeSwitcher.tsx` & `Sidebar.tsx`**: Persistent Left Activity Bar (`Alt+W/T/O/J/C/V/M/S/H/E`), Studio mode tab, `Edit in Studio` / `COMFY` badges, and retractable `WORKFLOWS` sidebar (`PanelLeftClose`/`PanelLeftOpen`, `Ctrl+B`, `forgehub.sidebarCollapsed`, plus toggling when clicking the already-active Workflows icon or pressing `Alt+W`).
- **`components/WorkflowDocDrawer.tsx`**: Interactive workflow Markdown guide (`react-markdown` + `remark-gfm`) toggled from the submission header (`Ctrl+Shift+D`) when `workflow.has_doc` is true. Supports resizable left edge (`forgehub.docWidth`, 380–920px), Pin/Split-Pane vs overlay mode (`forgehub.docPinned`), clickable `##` TOC, `prompt` copy/insert cards, and `forgehub-preset` 1-click recipe cards.
- **`components/AccountBalancesBar.tsx` & `GET /balances`**: Compact pill strip in the global 28px bottom Status Bar (`<footer>`, right of `EndpointSwitcher`) displaying RunPod USD balance, Comfy.org credits (with `platform.comfy.org` fallback), and Google Cloud Translate monthly free-tier usage, with 60s TTL cache and per-provider refresh (`?force=true&provider=...`).
- **`POST /translator/gemini-models` & `POST /translator/describe-image`**: Queries Google's `ListModels` API (`generateContent` `gemini-*` text models) to populate the dynamic Gemini model selector in `SettingsDialog.tsx`, and dispatches a minimal 3-node V2 `prompt_graph` (`LoadImage` → `QwenVL_Unified` → `PixaromaShowText`) to RunPod (`Qwen3.8-27B-Heretic-RVN-Q4_K_M.gguf`, `IMG › Detailed`, `keep_model_loaded: false`) for manual image-to-English description extraction.
- **`components/EndpointSwitcher.tsx`**: Reusable bottom-left RunPod endpoint switcher embedded in `Sidebar.tsx`, `LibrarySidebar.tsx`, and `VideoEditorView.tsx` (via `endpointSwitcherNode` in `App.tsx`); shows the active Pod/Serverless friendly name with full ID/URL on hover, refreshes live endpoints via `GET /runpod/endpoints` on click, and auto-saves selection (plus Network Volume S3 bucket/datacenter) via `PUT /settings`.
- **`components/JobTimingMetrics.tsx`**: Shared timing breakdown renderer (`computeJobTimings`) used in `JobsHistoryDrawer.tsx` and `JobInspectorPanel.tsx` to display `Batch queue`, `Queue`, `Exec`, `DL`, and end-to-end `Total` (`batch_wait_ms + delay_ms + execution_ms + download_ms`).
- **`components/JobsHistoryView.tsx` & `JobsHistoryDrawer.tsx`**: Paginated job history (`continuous` load-more vs `paged` controls synced with gallery settings), `reqIdRef` stale-response guard, `sort` selector, `DateTimelineBar` date-range jumping (`/jobs/timeline` in `JobsHistoryView`), and top-right `Copy`/`Copied` buttons on Prompt, Expanded Prompt, Inputs, and `job.texts` boxes.
- **`components/runpod/RunpodControlCenterView.tsx` & `CreateComputeModal.tsx`**: Unified RunPod Control Center (`Alt+R`) with three tabs:
  - **Compute**: Pod & Serverless cards with inline rename (`PATCH /runpod/pods/{id}`, `PATCH /runpod/serverless/{id}`), Pod lifecycle (`start`/`stop`/`restart`/`+1h`/`Free VRAM`/`terminate`), Serverless queue purge & delete (`DELETE /runpod/serverless/{id}`), quick **Logs** shortcut, live **Storage Populate Monitor** card, and unified `CreateComputeModal.tsx` (Pod/Serverless switcher, 4 presets incl. auto-terminating **Populate Storage**, Docker Hub tag picker `/runpod/docker-tags`, region-aware GPU/CPU & dynamic 13-pool Serverless catalog `/runpod/catalog/hardware`, inline volume creation with datacenter availability panel `/runpod/catalog/datacenters`, and multi-select `MODEL_PROFILES` with volume size check).
  - **Logs**: Target selector for any Pod or Serverless endpoint, Serverless worker health bar + active worker picker (`/runpod/serverless/{id}/workers`, `.../logs`, SSE `.../logs/stream`), Pod log fallback via RunPod REST v2 (`/v2/pods/{id}/logs`), auto-scroll, filter, clear, copy, download, and error/warning line highlighting.
  - **Volumes & Storage**: Regional **Network Volumes** (create with `min 10 GB`, `⚡ High-Perf` badge, live monthly cost estimate, datacenter `GPUs`/`CPUs` availability panel, and non-blocking no-CPU warning with cheapest-GPU cost/time estimate; inline **Extend / Rename** with irreversible warning; **Populate** 1-click shortcut supporting CPU or auto-terminating GPU fallback; **Delete** with in-use guard + name confirmation) and **Global Volumes** (`/runpod/global-volumes` list, create, rename, delete). Plus a persistent top financial summary bar across all Control Center tabs (balance, active burn rate, `< 7d` / `< 24h` runway warnings, and storage-only runway).
- **`i18n.ts`**: Translations in `en`, `it`, `es`, `pt` (all keys MUST exist in all 4 locales; enforced by `.agents/rules/i18n-policy.md`).
- **`components/OnboardingWizard.tsx` & `App.tsx`**: Streamlined 2-step onboarding flow (**1. Language** → **2. RunPod API key**) that saves the API key, redirects directly to the **RunPod Control Center** (`setAppMode("runpod")`), and refreshes the RunPod balance.
- **`electron/main.ts`, `electron/preload.ts`, `api.ts`, `App.tsx`**: Status Bar zoom controls (`-`, `100%`, `+`, `0.5`–`2.0` in `0.1` steps, `iviai.uiZoom` in `localStorage`) available in both Electron (`webContents.setZoomFactor` IPC + `before-input-event` & `Ctrl/Cmd + Wheel`) and browser (`document.documentElement.style.zoom`); non-macOS Electron native menu bar removal; and browser fallbacks to `/system/update-check`, `/system/select-directory`, and `/system/open-path`.

### Tests (`tests/`)
- `tests/test_comfy_cloud_p1.py` — Partner key, target-directed media patching, empty media pruning, remote asset cleanup + restart persistence.
- `tests/test_comfy_cloud_phase1.py` — Comfy Cloud client, settings, store.
- `tests/test_comfy_cloud_phase2.py` — Executor, media upload, polling, `core/ASSET`, v2 status/error.
- `tests/test_comfy_cloud_phase3.py` — UI-to-API, subgraphs, `DynamicCombo`, `Primitive*` fan-out, validator, `Prompt Assist`, `Seed -1`, sync, clone.
- `tests/test_comfy_cloud_phase5_e2e.py` — End-to-end FastAPI `TestClient` lifecycle.
- `tests/test_meta_v2_roles.py` — Schema v2 roles, v1→v2 migration, validator role rules, multi-seed randomization, `patch_mode: "media_only"`.
- `tests/test_serverless.py` — RunPod Serverless/Pod URL routing, `_resolve_endpoint_id` precedence (pinned `endpoint_id` > configured Pod URL / Serverless ID > `endpoint_name` fallback), and download deduplication.
- `tests/test_job_timing_breakdown.py` — `0ms` timing preservation, Comfy Cloud v2 timestamp extraction, `batch_wait_ms` capture, and idempotent SQLite historical timing migration.
- `tests/test_job_store.py` — Job CRUD, legacy output migration, `/outputs/{filename}/job` lookup, `/jobs` pagination/date/sort filters, and `/jobs/timeline`.
- `tests/test_mmh3_twopass_workflow.py` — `MiniMaxH3-TwoPass-R2VA` and `MiniMaxH3-TwoPass-V2` schema v2 validation, sparse `media_slots`/`media_targets` alignment (FL2VA, R2VA, Hybrid), and transitive `_bypass_nodes` rewiring.
- `tests/test_workflow_docs.py` — Sidecar `.md` discovery, `doc_file` resolution, language fallback, path-traversal guard, and `GET /workflows/{id}/doc` endpoint.
- `tests/test_ffmpeg_manager.py` — FFmpeg resolution precedence, env override, managed cache, `IVIAI_FFMPEG_AUTO_DOWNLOAD` toggle, and platform asset mapping.
- `tests/test_launcher_and_native.py` — Custom browser CLI tokenization (quoted profiles, `{url}` placeholder/append), `none` mode, release version comparison, cross-origin `403` guard on `/system/*`, and browser settings round-trip.
- `tests/test_runpod_pod_auth.py` — `is_runpod_platform_url` host boundary, per-Pod `iviai_pod_*` token generation/storage/deletion, multi-PC auto-discovery, 1-time HTTP 401 refresh retry, and zero fallback to `RUNPOD_API_KEY`.
- `tests/test_wildcards.py` — Wildcard expansion, seeded `random.Random` reproducibility, weighted sampling without replacement, and quantifier selection.

## Data Models & Storage

### Storage Layout
```text
ForgeHub/
├── workflows/                              # Official RunPod workflows (read-only)
└── data/storage/
    ├── jobs.db                             # SQLite job/batch persistence (WAL mode)
    ├── cache/comfy_object_info.json        # Cached /api/object_info (TTL 1h)
    └── custom_workflows/
        ├── runpod/                         # Cloned/custom RunPod (<id>.json + .meta.json)
        └── comfy-cloud/                    # Imported Comfy.org (<id>.json + .meta.json)
```

### Backend HTTP Endpoints (`forgehub_backend/main.py`)
| Method & Route | Purpose |
| :--- | :--- |
| `GET /workflows/{workflow_id}/doc` | Returns the workflow's resolved Markdown guide (`WorkflowDocResponse`). |
| `POST /comfy-cloud/test` | Tests connectivity and credentials via `GET /api/user`. |
| `GET /comfy-cloud/workflows` | Lists remote workflows (`GET /api/userdata?dir=workflows/&recurse=true`) matched against local imports. |
| `POST /comfy-cloud/workflows/download` | Downloads remote workflow + `object_info`, converts UI → API, returns `draft_meta` + `nodes` + `warnings`. |
| `POST /comfy-cloud/workflows/{workflow_id}/sync` | Re-downloads remote graph, merges while preserving `.meta.json` customizations, returns orphans/new recommendations. |
| `DELETE /comfy-cloud/workflows/remote` | Deletes remote file on Comfy.org (`DELETE /api/userdata/{path}`). |
| `POST /workflows/inspect` | Inspects a local JSON (API or UI) and generates `draft_meta` without saving to disk. |
| `POST /workflows/validate` | Runs `validate_workflow_meta(workflow, meta)` and returns `{valid, has_errors, has_warnings, summary, issues}`. |
| `GET /workflows/{workflow_id}/inspect` | Loads existing workflow (custom or official) for editing/viewing in Studio. |
| `POST /workflows/{workflow_id}/clone` | Clones official RunPod workflow into `custom_workflows/runpod/`. |
| `POST /workflows/custom` | Creates custom workflow on disk (`runpod` or `comfy_cloud`). |
| `PUT /workflows/custom/{workflow_id}` | Updates custom workflow/meta (`403` for official workflows). |
| `DELETE /workflows/custom/{workflow_id}` | Deletes local custom workflow (and optionally remote if `?delete_remote=true`). |

### `.meta.json` Schema v2
- **Workflow (`WorkflowMeta`):** `id`, `name`, `category`, `description`, `tags`, `order`, `outputs`, `schema_version` (`2`), `format` (`"api"` | `"ui"`), `provider` (`"runpod"` | `"comfy_cloud"`), `is_custom`, `remote_source_path`, `base_workflow_id`, `comfy_cloud_url`, `send_comfy_org_key` (`bool | null`), `remote_media_cleanup` (`"inherit"` | `"off"` | `"outputs"` | `"all"`), `bypass_groups` (`{"<group>": ["<node_id>", ...]}`), plus RunPod fields (`handler`, `remote_file`, `endpoint_id`, `endpoint_name`, `requires_endpoint`, `public_endpoint`, `price_hint`).
- **Parameter (`WorkflowParameter`):**
  - *Identity & Routing:* `key`, `role` (`none`, `primary_prompt`, `prompt_modifier`, `random_seed`, `enhancer_toggle`, `bypass_toggle`, `media_image`, `media_video`, `media_audio`, `resolution_split`), `target` (`"node:<node_id>:<widget>"`, `"prompt"`, `"bypass_group:<name>"`, `"job"`), `targets` (ordered `list[str]` for multi-image), `prepend` (`bool`).
  - *Presentation (`RecipeForm.tsx`):* `type` (`"text"` | `"int"` | `"float"` | `"bool"` | `"select"` | `"images"` | `"video"` | `"audio"`), `widget` (`"auto"` | `"aspect_ratio"` | `"searchable_select"` | `"toggle"` | `"chips"` | `"textarea"` | `"wildcard_textarea"`), `section`, `wildcard_prefix`, `parent`, `splits`, `cast`, `max`.

### UI-to-API Pipeline (`workflow_inspector.py`) & Validation
1. Detects API format (`_is_api_format`) or loads `definitions.subgraphs` by UUID.
2. Recursively flattens subgraphs (`_flatten_graph`) with `<inst_id>:` prefixes, resolving `Reroute` and `inputNode` (`-10`) / `outputNode` (`-20`).
3. Aligns `widgets_values` via `_ordered_widget_specs_from_input_def` using `object_info` (advancing on linked widgets, skipping `control_after_generate`, recursively handling `COMFY_DYNAMICCOMBO_V3` with `.` separator).
4. Selectively synthesizes `Primitive*` nodes (`_primitive_class_and_default`) only for fan-out (`2+` consumers) or `forceInput`/`*` links (never `COMBO`).
5. **`validate_workflow_meta`** checks 18+ conditions:
   - *Errors:* `empty_key`, `duplicate_key`, `invalid_node_target`, `missing_node`, `missing_widget`, `connected_input_link`, `invalid_split_target`.
   - *Warnings:* `broken_node_target`, `ignored_job_param`, `missing_primary_prompt`, `unknown_target`, `type_mismatch`, `invalid_split_option`, `empty_select_options`, `default_not_in_options`, `empty_bypass_group`, `missing_bypass_node` *(auto-fix)*, `orphan_bypass_toggle`, `enhance_without_prompt`, `missing_media_loader`, `duplicate_media_target`, `max_exceeds_targets` *(auto-fix: `clamp_max_to_targets`)*, `disconnected_media_loader`, `ambiguous_media_target` *(auto-fix: `bind_all_image_loaders`)*, `empty_outputs`.
   - *Info:* `legacy_node_target` *(auto-fix)*, `partner_node_detected` *(auto-fix)*.

## External Integrations & Contracts

| Integration / Operation | Endpoint / Mechanism | Critical Contract |
| :--- | :--- | :--- |
| Comfy Cloud Auth | All requests | Send **both** `X-API-Key` (v1) **and** `Authorization: Bearer <key>` (v2). |
| Comfy Cloud User / Schema | `GET /api/user`, `/api/userdata`, `/api/object_info` | v1 endpoints (`object_info` cached 1h). |
| Comfy Cloud Media Upload | `POST /api/v2/assets` | Streaming multipart: send `content_type` and `file_path` **before** `file` (must be last). |
| Comfy Cloud Graph Ref | `LoadImage` / `LoadVideo` / `LoadAudio` | Inject `{"__type": "core/ASSET", "info": {"id": "<uuid>", "file_path": "..."}}`. |
| Comfy Cloud Job Submit | `POST /api/v2/jobs` | JSON body: `{"workflow": <api_graph>}` (+ optional `Idempotency-Key`, optional `extra_data: {"api_key_comfy_org": ...}` in-memory only). |
| Comfy Cloud Polling / Cleanup | `GET /api/v2/jobs/{id}`, `POST .../cancel`, `DELETE /api/v2/assets/{id}` | Map `succeeded` → `COMPLETED`, `canceling` → `IN_PROGRESS`, `JobError` dict → `message`, relative URLs → `base_url + url`. Cleanup runs best-effort after `stat.st_size > 0`. |
| RunPod Custom v2 | `executor.py` → `runpod-minimax-h3` | Send `patch_mode: "media_only"` (+ ordered `media_targets`) for graph-resolved custom v2 workflows, skipping legacy `_patch()` heuristics. |

## Job Queue, Concurrency & Endpoint Binding

### Endpoint Binding (Submission-Time Snapshot)
- On every `POST /execute` (`forgehub_backend/main.py`), the backend resolves the target endpoint **immediately at submission time** via `_resolve_endpoint_id(meta)` (precedence: pinned `meta.endpoint_id` → active status-bar selection `SETTINGS.runpod_endpoint_id` → `meta.endpoint_name` fallback).
- **Single executions (`repeat_count <= 1`):** Dispatched immediately via `RunPodServerlessBackend.queue()` (`forgehub_backend/executor.py`). The resolved endpoint is bound to `self._job_endpoints[job_id]` and persisted in SQLite (`jobs.endpoint_id`). All subsequent status polling, output downloads, and cancellations continue targeting that bound endpoint even if the user switches the status-bar Pod/Serverless afterwards.
- **Batch executions (`repeat_count > 1`):** The resolved endpoint is snapshotted into `BatchRecord.endpoint_id` when the batch starts. Every pending iteration dispatched later by `_make_batch_submitter()` uses `batch.endpoint_id`, so switching the status-bar endpoint mid-batch does not redirect remaining iterations.

### Queue & Concurrency Scope (`batch_concurrency` / `max_in_flight`)
- `SETTINGS.batch_concurrency` (captured per batch as `BatchRecord.max_in_flight`) is enforced **per batch** inside `_run_batch()` (`stats["active"] < max(1, batch.max_in_flight)`), **not** as a global concurrency limit across separate submissions.
- **Separate single submissions on different endpoints:** Dispatched immediately without waiting for earlier jobs to finish; jobs execute **in parallel** on their respective endpoints even when `batch_concurrency = 1`.
- **Separate single submissions on the same endpoint:** Also dispatched immediately by the Studio; queueing (`IN_QUEUE`) is handled remotely by RunPod Serverless (e.g., `workersMax = 1`) or the Pod's ComfyUI queue.
- **Separate batches (`repeat_count > 1`):** Each batch runs its own independent `_run_batch()` loop with its own `max_in_flight` and `batch.endpoint_id`, so two batches targeting different endpoints execute concurrently.

## Non-Negotiable Architectural Invariants

1. **`Key` / `Role` / `Target` / `Widget` separation (schema `v2`):**
   - `Key` is strictly the unique form/state identifier (`values[key]`). In `v2`, `key` carries no runtime or visual behavior.
   - `Role` (`param_roles.py` / `paramRoles.ts`) defines runtime behavior. Official `v1` metas without `role` fall back via `effective_role()`. Custom workflows in Studio are always migrated to `schema_version: 2`.
   - `Target` is the physical graph address (`node:<node_id>:<widget>`, `"prompt"`, `"bypass_group:<name>"`, or `"job"`), read-only in Studio. Multi-image parameters may declare `targets: list[str]`.
   - `Widget` controls UI presentation only.
   - `node_id` can contain colons when flattened from subgraphs (e.g., `"58:15"`, `"459:in_0"`). **ALWAYS use `rsplit(":", 1)`**, never `split(":", 1)`.
2. **Official RunPod workflows are immutable:** Never modify files in `ForgeHub/workflows/` via Studio or create `workflow_overrides/`. Editable RunPod copies live only in `data/storage/custom_workflows/runpod/`.
3. **Comfy Cloud API v1 vs v2 contract:** Dual auth headers (`X-API-Key` + `Authorization: Bearer`), `"workflow"` key on `POST /api/v2/jobs`, `content_type` → `file_path` → `file` order on `POST /api/v2/assets`, and `core/ASSET` refs.
4. **UI-to-API conversion rules (`workflow_inspector.py`):** `widgets_values` cursor in `expand_subgraph()` MUST advance on **all** widget inputs (even linked ones) and skip `control_after_generate` strings after seeds. `COMFY_DYNAMICCOMBO_V3` sub-widgets use `.` separator. Synthesize `Primitive*` **only** for fan-out (`len(consumers) > 1`) or `forceInput`/`*` consumers, never for `COMBO`.
5. **Seed `-1 = random`:** Seed widgets import with `default: -1`. `_submit_single_job()` replaces negative integers on seed targets with `secrets.randbelow(2**53)` and logs the actual seed in `parameters_expanded`.
6. **React card identity in `WorkflowStudioView.tsx`:** Never key parameter cards by `p.key`. Use `paramUids` and `expandedAdvancedUids` kept in lockstep with `draftMeta.parameters`.
7. **Comfy Cloud empty media pruning & remote cleanup:** Empty exposed `node:<id>:<widget>` media parameters (and unused `targets[len(vals):]`) are pruned per-job via `unfed_media_nodes` + `_prune_nodes()` without mutating stored JSONs. Orphaned `LoadImage` nodes (`_connected_node_ids`) are also pruned. Remote `DELETE /api/v2/assets/{id}` runs best-effort only after confirmed local write (`stat.st_size > 0`), with `_remote_cleanup` and `_remote_input_asset_ids` persisted in `jobs.inputs_json`.
8. **Studio editing safety (`WorkflowStudioView.tsx` + `App.tsx`):** `isDirty` is computed against `savedSnapshot`. `handleSave()` returns `Promise<boolean>` and captures a fresh snapshot before `onWorkflowsChanged()` navigates away. Undo/Redo (`draftMetaRef` + `pushUndoSnapshot`) computes `next` outside React state updaters. `studioModeGuardRef` intercepts `Ctrl+1..3` when `hasUnsavedChanges` is true; `localStorage` recovery drafts (`forgehub.studioRecovery.<id>`) are cleared on Save, Revert, Discard, or Delete.
9. **RunPod credential boundary & per-Pod token isolation (`runpod_auth.py`):** Account-level `RUNPOD_API_KEY` (`get_runpod_api_key()`) is strictly restricted to official RunPod platform hosts (`is_runpod_platform_url`: `api.runpod.io`, `api.runpod.ai`) and is never injected into Pods or sent to `*.proxy.runpod.net` or external URLs. Pods receive dedicated `iviai_pod_*` bearer tokens (`default_data_dir/pod_tokens.json`, machine-local outside `storage_dir`) resolved via `resolve_pod_token()` with zero fallback to `RUNPOD_API_KEY`.

## Configuration & Environment

| Variable / Setting | Purpose | Required |
| :--- | :--- | :--- |
| `COMFY_CLOUD_API_KEY` | API key for `cloud.comfy.org` (v1 & v2). | For Comfy Cloud |
| `COMFY_CLOUD_BASE_URL` | Comfy Cloud base URL (default `https://cloud.comfy.org`). | No |
| `COMFY_CLOUD_SEND_PARTNER_KEY` | Global opt-in (`true`/`false`, default `false`) to send `extra_data.api_key_comfy_org` for Partner Nodes. | No |
| `COMFY_CLOUD_REMOTE_CLEANUP` | Global remote asset cleanup policy (`off` \| `outputs` \| `all`, default `off`). | No |
| `IVIAI_FFMPEG_BIN` / `FORGEHUB_FFMPEG_BIN` | Explicit path override to a local `ffmpeg` binary. | No |
| `IVIAI_FFMPEG_AUTO_DOWNLOAD` / `FORGEHUB_FFMPEG_AUTO_DOWNLOAD` | Enable/disable on-demand static FFmpeg download into `default_data_dir/bin` (default `1`). | No |

### Verification Commands (Windows PowerShell 5.1)
- Shell uses `;` (not `&&`). Always use `npm.cmd` (not `npm.ps1`).
- Every `i18n.ts` key must be added to `Translations` and all 4 locales (`en`, `it`, `es`, `pt`).
- **Backend tests:**
  ```

## V1 Compatibility, Ephemeral V2 Execution & Upstream Diff Importer

- **Endpoint Capability Probing (`main.py`):** `GET /runpod/endpoint-capabilities` probes the active RunPod worker's `/health` endpoint (60s TTL cache on success, 10s on error) to detect `v2_only` workers.
- **Ephemeral V1→V2 Execution (`_submit_single_job`):** When a V1 workflow (`schema_version < 2`, non-PE) is submitted to a `v2_only` worker, ForgeHub transpiles it in memory via `transpile_v1_to_v2()` and dispatches `patch_mode: "media_only"` + resolved `prompt_graph` without persisting any clone to `custom_workflows_dir` (returning HTTP 422 if unmapped parameters remain).
- **Standalone V1 / Upstream Importer (`workflow_diff.py`, `WorkflowCatalog`):**
  - `GET /workflows/upstream/list` lists workflows from an upstream GitHub repository (default `huchukato/ForgeHub@main`) annotated with `local_exists` and `v2_derivatives`.
  - `POST /workflows/import-v1/preview` computes structured `graph_diff` (nodes/models/inputs) and `meta_diff` (parameters) plus a V2 transpilation readiness preview.
  - `POST /workflows/import-v1/apply` supports `save_v1`, `save_v1_and_v2`, and `save_v2_only`, preserving user UI customizations on existing V2 derivatives via `merge_v2_customizations()`.

### Prompt Translator
- **Backend (`forgehub_backend/translator.py`, `models.py`, `main.py`, `job_store.py`)**:
  - `POST /translate` routes to `google_free`, `google_cloud` (tracking monthly usage in `store_meta`), `gemini`, or `llm` with `[[FHn]]` token protection and a 200-entry LRU cache (keyed by provider, languages, text, images, and active Gemini model). `_translate_llm` automatically retries text-only and returns `TranslateResponse.warning` when an OpenAI-compatible LLM rejects multimodal image payloads (`400`/`415`/`422`).
  - `POST /translator/describe-image` resolves the active workflow's RunPod endpoint (via `_get_catalog().get_workflow()` + `_resolve_endpoint_id()`) or `SETTINGS.runpod_endpoint_id`, encodes the uploaded image as raw base64 in `images`, probes `/object_info/QwenVL_Unified` for `IMG › Detailed` + `GGUF: Qwen3.8-27B-Heretic-RVN-Q4_K_M.gguf`, executes a 3-node V2 `prompt_graph` (`LoadImage` → `QwenVL_Unified` with `keep_model_loaded: false` → `PixaromaShowText`) via `run()`/`wait_for_completion()`, and returns the cleaned `texts["Final prompt"]`.
  - `jobs.prompt_translation_json` stores `PromptTranslation` alongside each job without altering workflow `parameters`, and `list_jobs(q=...)` includes it in bilingual search.
- **Frontend (`PromptTranslatorView.tsx`, `ModeSwitcher.tsx`, `SettingsDialog.tsx`, `App.tsx`, `api.ts`)**:
  - Electron exposes `app:get-locale` via IPC for automatic native language detection (`translatorLanguages.ts`).
  - `PromptTranslatorView.tsx` uses two explicit directional translation buttons (`Native → English` and `English → Native`, with no auto-translate), an inline Gemini model selector (when `provider === "gemini"`), and an explicit **Save as default** button persisting `translator_provider` and `translator_gemini_model` via `PUT /settings`.
  - A collapsible, state-isolated **Translation Playground** sits below the main prompt panels with its own directional buttons, `Clear`, `Copy`, and `Insert into main` actions (never affecting `Apply` or workflow drafts).
  - The **Describe (QwenVL)** button in **Job Input Media** populates or appends (`\n\n`) only to the English prompt without auto-translating, and honors global `mediaHidden` (`outputsHidden` / `Alt+H`) across both the main preview and thumbnail strip.
  - `ForgeHubClient.inputUrl(filename)` resolves uploaded input media via `/outputs/{filename}?type=input`.powershell
  Set-Location "c:\Users\marco\source\ForgeHub-Companion\ForgeHub"
  .\.venv\Scripts\python.exe -m pytest tests\test_comfy_cloud_p1.py tests\test_comfy_cloud_phase1.py tests\test_comfy_cloud_phase2.py tests\test_comfy_cloud_phase3.py tests\test_comfy_cloud_phase5_e2e.py tests\test_meta_v2_roles.py tests\test_serverless.py
  ```

## V1 Compatibility, Ephemeral V2 Execution & Upstream Diff Importer

- **Endpoint Capability Probing (`main.py`):** `GET /runpod/endpoint-capabilities` probes the active RunPod worker's `/health` endpoint (60s TTL cache on success, 10s on error) to detect `v2_only` workers.
- **Ephemeral V1→V2 Execution (`_submit_single_job`):** When a V1 workflow (`schema_version < 2`, non-PE) is submitted to a `v2_only` worker, ForgeHub transpiles it in memory via `transpile_v1_to_v2()` and dispatches `patch_mode: "media_only"` + resolved `prompt_graph` without persisting any clone to `custom_workflows_dir` (returning HTTP 422 if unmapped parameters remain).
- **Standalone V1 / Upstream Importer (`workflow_diff.py`, `WorkflowCatalog`):**
  - `GET /workflows/upstream/list` lists workflows from an upstream GitHub repository (default `huchukato/ForgeHub@main`) annotated with `local_exists` and `v2_derivatives`.
  - `POST /workflows/import-v1/preview` computes structured `graph_diff` (nodes/models/inputs) and `meta_diff` (parameters) plus a V2 transpilation readiness preview.
  - `POST /workflows/import-v1/apply` supports `save_v1`, `save_v1_and_v2`, and `save_v2_only`, preserving user UI customizations on existing V2 derivatives via `merge_v2_customizations()`.

### Prompt Translator
- **Backend (`forgehub_backend/translator.py`, `models.py`, `main.py`, `job_store.py`)**:
  - `POST /translate` routes to `google_free`, `google_cloud` (tracking monthly usage in `store_meta`), `gemini`, or `llm` with `[[FHn]]` token protection and a 200-entry LRU cache (keyed by provider, languages, text, images, and active Gemini model). `_translate_llm` automatically retries text-only and returns `TranslateResponse.warning` when an OpenAI-compatible LLM rejects multimodal image payloads (`400`/`415`/`422`).
  - `POST /translator/describe-image` resolves the active workflow's RunPod endpoint (via `_get_catalog().get_workflow()` + `_resolve_endpoint_id()`) or `SETTINGS.runpod_endpoint_id`, encodes the uploaded image as raw base64 in `images`, probes `/object_info/QwenVL_Unified` for `IMG › Detailed` + `GGUF: Qwen3.8-27B-Heretic-RVN-Q4_K_M.gguf`, executes a 3-node V2 `prompt_graph` (`LoadImage` → `QwenVL_Unified` with `keep_model_loaded: false` → `PixaromaShowText`) via `run()`/`wait_for_completion()`, and returns the cleaned `texts["Final prompt"]`.
  - `jobs.prompt_translation_json` stores `PromptTranslation` alongside each job without altering workflow `parameters`, and `list_jobs(q=...)` includes it in bilingual search.
- **Frontend (`PromptTranslatorView.tsx`, `ModeSwitcher.tsx`, `SettingsDialog.tsx`, `App.tsx`, `api.ts`)**:
  - Electron exposes `app:get-locale` via IPC for automatic native language detection (`translatorLanguages.ts`).
  - `PromptTranslatorView.tsx` uses two explicit directional translation buttons (`Native → English` and `English → Native`, with no auto-translate), an inline Gemini model selector (when `provider === "gemini"`), and an explicit **Save as default** button persisting `translator_provider` and `translator_gemini_model` via `PUT /settings`.
  - A collapsible, state-isolated **Translation Playground** sits below the main prompt panels with its own directional buttons, `Clear`, `Copy`, and `Insert into main` actions (never affecting `Apply` or workflow drafts).
  - The **Describe (QwenVL)** button in **Job Input Media** populates or appends (`\n\n`) only to the English prompt without auto-translating, and honors global `mediaHidden` (`outputsHidden` / `Alt+H`) across both the main preview and thumbnail strip.
  - `ForgeHubClient.inputUrl(filename)` resolves uploaded input media via `/outputs/{filename}?type=input`.
- **Frontend build (`tsc --noEmit` + `vite` + `electron`):**
  ```

## V1 Compatibility, Ephemeral V2 Execution & Upstream Diff Importer

- **Endpoint Capability Probing (`main.py`):** `GET /runpod/endpoint-capabilities` probes the active RunPod worker's `/health` endpoint (60s TTL cache on success, 10s on error) to detect `v2_only` workers.
- **Ephemeral V1→V2 Execution (`_submit_single_job`):** When a V1 workflow (`schema_version < 2`, non-PE) is submitted to a `v2_only` worker, ForgeHub transpiles it in memory via `transpile_v1_to_v2()` and dispatches `patch_mode: "media_only"` + resolved `prompt_graph` without persisting any clone to `custom_workflows_dir` (returning HTTP 422 if unmapped parameters remain).
- **Standalone V1 / Upstream Importer (`workflow_diff.py`, `WorkflowCatalog`):**
  - `GET /workflows/upstream/list` lists workflows from an upstream GitHub repository (default `huchukato/ForgeHub@main`) annotated with `local_exists` and `v2_derivatives`.
  - `POST /workflows/import-v1/preview` computes structured `graph_diff` (nodes/models/inputs) and `meta_diff` (parameters) plus a V2 transpilation readiness preview.
  - `POST /workflows/import-v1/apply` supports `save_v1`, `save_v1_and_v2`, and `save_v2_only`, preserving user UI customizations on existing V2 derivatives via `merge_v2_customizations()`.

### Prompt Translator
- **Backend (`forgehub_backend/translator.py`, `models.py`, `main.py`, `job_store.py`)**:
  - `POST /translate` routes to `google_free`, `google_cloud` (tracking monthly usage in `store_meta`), `gemini`, or `llm` with `[[FHn]]` token protection and a 200-entry LRU cache (keyed by provider, languages, text, images, and active Gemini model). `_translate_llm` automatically retries text-only and returns `TranslateResponse.warning` when an OpenAI-compatible LLM rejects multimodal image payloads (`400`/`415`/`422`).
  - `POST /translator/describe-image` resolves the active workflow's RunPod endpoint (via `_get_catalog().get_workflow()` + `_resolve_endpoint_id()`) or `SETTINGS.runpod_endpoint_id`, encodes the uploaded image as raw base64 in `images`, probes `/object_info/QwenVL_Unified` for `IMG › Detailed` + `GGUF: Qwen3.8-27B-Heretic-RVN-Q4_K_M.gguf`, executes a 3-node V2 `prompt_graph` (`LoadImage` → `QwenVL_Unified` with `keep_model_loaded: false` → `PixaromaShowText`) via `run()`/`wait_for_completion()`, and returns the cleaned `texts["Final prompt"]`.
  - `jobs.prompt_translation_json` stores `PromptTranslation` alongside each job without altering workflow `parameters`, and `list_jobs(q=...)` includes it in bilingual search.
- **Frontend (`PromptTranslatorView.tsx`, `ModeSwitcher.tsx`, `SettingsDialog.tsx`, `App.tsx`, `api.ts`)**:
  - Electron exposes `app:get-locale` via IPC for automatic native language detection (`translatorLanguages.ts`).
  - `PromptTranslatorView.tsx` uses two explicit directional translation buttons (`Native → English` and `English → Native`, with no auto-translate), an inline Gemini model selector (when `provider === "gemini"`), and an explicit **Save as default** button persisting `translator_provider` and `translator_gemini_model` via `PUT /settings`.
  - A collapsible, state-isolated **Translation Playground** sits below the main prompt panels with its own directional buttons, `Clear`, `Copy`, and `Insert into main` actions (never affecting `Apply` or workflow drafts).
  - The **Describe (QwenVL)** button in **Job Input Media** populates or appends (`\n\n`) only to the English prompt without auto-translating, and honors global `mediaHidden` (`outputsHidden` / `Alt+H`) across both the main preview and thumbnail strip.
  - `ForgeHubClient.inputUrl(filename)` resolves uploaded input media via `/outputs/{filename}?type=input`.powershell
  Set-Location "c:\Users\marco\source\ForgeHub-Companion\ForgeHub\forgehub-app"
  npm.cmd run build
  ```

## V1 Compatibility, Ephemeral V2 Execution & Upstream Diff Importer

- **Endpoint Capability Probing (`main.py`):** `GET /runpod/endpoint-capabilities` probes the active RunPod worker's `/health` endpoint (60s TTL cache on success, 10s on error) to detect `v2_only` workers.
- **Ephemeral V1→V2 Execution (`_submit_single_job`):** When a V1 workflow (`schema_version < 2`, non-PE) is submitted to a `v2_only` worker, ForgeHub transpiles it in memory via `transpile_v1_to_v2()` and dispatches `patch_mode: "media_only"` + resolved `prompt_graph` without persisting any clone to `custom_workflows_dir` (returning HTTP 422 if unmapped parameters remain).
- **Standalone V1 / Upstream Importer (`workflow_diff.py`, `WorkflowCatalog`):**
  - `GET /workflows/upstream/list` lists workflows from an upstream GitHub repository (default `huchukato/ForgeHub@main`) annotated with `local_exists` and `v2_derivatives`.
  - `POST /workflows/import-v1/preview` computes structured `graph_diff` (nodes/models/inputs) and `meta_diff` (parameters) plus a V2 transpilation readiness preview.
  - `POST /workflows/import-v1/apply` supports `save_v1`, `save_v1_and_v2`, and `save_v2_only`, preserving user UI customizations on existing V2 derivatives via `merge_v2_customizations()`.

### Prompt Translator
- **Backend (`forgehub_backend/translator.py`, `models.py`, `main.py`, `job_store.py`)**:
  - `POST /translate` routes to `google_free`, `google_cloud` (tracking monthly usage in `store_meta`), `gemini`, or `llm` with `[[FHn]]` token protection and a 200-entry LRU cache (keyed by provider, languages, text, images, and active Gemini model). `_translate_llm` automatically retries text-only and returns `TranslateResponse.warning` when an OpenAI-compatible LLM rejects multimodal image payloads (`400`/`415`/`422`).
  - `POST /translator/describe-image` resolves the active workflow's RunPod endpoint (via `_get_catalog().get_workflow()` + `_resolve_endpoint_id()`) or `SETTINGS.runpod_endpoint_id`, encodes the uploaded image as raw base64 in `images`, probes `/object_info/QwenVL_Unified` for `IMG › Detailed` + `GGUF: Qwen3.8-27B-Heretic-RVN-Q4_K_M.gguf`, executes a 3-node V2 `prompt_graph` (`LoadImage` → `QwenVL_Unified` with `keep_model_loaded: false` → `PixaromaShowText`) via `run()`/`wait_for_completion()`, and returns the cleaned `texts["Final prompt"]`.
  - `jobs.prompt_translation_json` stores `PromptTranslation` alongside each job without altering workflow `parameters`, and `list_jobs(q=...)` includes it in bilingual search.
- **Frontend (`PromptTranslatorView.tsx`, `ModeSwitcher.tsx`, `SettingsDialog.tsx`, `App.tsx`, `api.ts`)**:
  - Electron exposes `app:get-locale` via IPC for automatic native language detection (`translatorLanguages.ts`).
  - `PromptTranslatorView.tsx` uses two explicit directional translation buttons (`Native → English` and `English → Native`, with no auto-translate), an inline Gemini model selector (when `provider === "gemini"`), and an explicit **Save as default** button persisting `translator_provider` and `translator_gemini_model` via `PUT /settings`.
  - A collapsible, state-isolated **Translation Playground** sits below the main prompt panels with its own directional buttons, `Clear`, `Copy`, and `Insert into main` actions (never affecting `Apply` or workflow drafts).
  - The **Describe (QwenVL)** button in **Job Input Media** populates or appends (`\n\n`) only to the English prompt without auto-translating, and honors global `mediaHidden` (`outputsHidden` / `Alt+H`) across both the main preview and thumbnail strip.
  - `ForgeHubClient.inputUrl(filename)` resolves uploaded input media via `/outputs/{filename}?type=input`.
