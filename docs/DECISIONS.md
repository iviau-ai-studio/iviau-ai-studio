# Decision Log

Consolidated Architecture and Business Decision Records (ADRs) for **Workflow Studio** and **Comfy Cloud (`cloud.comfy.org`)** integration, plus field findings from live testing.

---

## ADR-001: Official RunPod Workflows Are Immutable

- **Date:** 2026-12-11
- **Status:** Accepted
- **Context:** Upstream workflow updates (`workflow_sync.py`) overwrite `ForgeHub/workflows/`. Allowing direct edits to official workflows would cause merge conflicts or lost user customizations.
- **Decision:** Keep `ForgeHub/workflows/` strictly read-only (return `403` on edit/delete attempts) and do not use a `workflow_overrides/` directory. RunPod customizations are created by cloning into `data/storage/custom_workflows/runpod/`.
- **Alternatives Considered:** Maintaining a `workflow_overrides/` patch directory on top of official workflows.
- **Consequences:** Upstream `workflow_sync.py` stays clean and conflict-free; custom RunPod workflows are self-contained and isolated from official updates.

---

## ADR-002: Definitive Separation Between `Key` (UI/State) and `Target` (Graph)

- **Date:** 2026-12-11
- **Status:** Accepted
- **Context:** Legacy `.meta.json` files relied on `target: "node"` with `key` encoding `<node_id>:<widget>`, so renaming `key` for UI behavior silently broke graph patching.
- **Decision:** Every inspected widget is created with `target: "node:<node_id>:<widget>"`, never `"node"`. Because subgraph `node_id`s contain colons (e.g., `459:458`), all parsing must use `rsplit(":", 1)`.
- **Alternatives Considered:** Keeping `target: "node"` and restricting `key` renaming in the Studio.
- **Consequences:** Users can freely rename `key` (e.g., `58:15:noise_seed` → `seed`) without breaking graph patching; all backend/frontend target parsers must use `rsplit(":", 1)`.

---

## ADR-003: Explicit `widget` Rendering with Smart Fallback

- **Date:** 2026-12-11
- **Status:** Accepted
- **Context:** Comfy.org workflows use arbitrary widget names (e.g., `79:aspect_ratio`), whereas legacy `RecipeForm.tsx` inferred UI controls from fixed `key` names (`image_size`, `prompt`).
- **Decision:** Introduce explicit `widget` values in `.meta.json` (`aspect_ratio`, `searchable_select`, `toggle`, `chips`, `textarea`, `wildcard_textarea`), automatically assigning `searchable_select` to lists with more than 50 items (e.g., `unet_name`, `lora_name`).
- **Alternatives Considered:** Relying solely on `key` naming conventions.
- **Consequences:** Arbitrary Comfy.org widget names render with rich controls while preserving fallback compatibility for legacy v1 metas.

---

## ADR-004: Selective `Primitive*` Node Synthesis in Subgraphs

- **Date:** 2026-12-11
- **Status:** Accepted
- **Context:** Synthesizing `Primitive*` nodes for every unlinked Subgraph input broke strict ComfyUI `COMBO` validations (`unet_name`, `scheduler`) and cluttered forms. Conversely, omitting them broke fan-out cases like `Qwen 2.1 T2I` where one `prompt` feeds both `TextGenerateV2.prompt` and `ComfySwitchNode.on_false`.
- **Decision:** During UI-to-API conversion, synthesize `Primitive*` nodes only when an unlinked Subgraph input (or `PrimitiveNode`) feeds **2+ consumers** or a **`forceInput`/`*`** input, and **never** for `COMBO` inputs. Inject single-consumer regular/COMBO values directly into the target node.
- **Alternatives Considered:** Synthesizing `Primitive*` for all Subgraph inputs, or never synthesizing them.
- **Consequences:** `COMBO` inputs validate cleanly and fan-out parameters stay unified under a single form field.

---

## ADR-005: Backend Resolution of `Seed (-1 = random)`

- **Date:** 2026-12-11
- **Status:** Accepted
- **Context:** ComfyUI's `control_after_generate: "randomize"` runs only in the ComfyUI web frontend, while Comfy.org API v2 requires non-negative integers (`>= 0`).
- **Decision:** Import seed widgets with `default: -1`. In `_submit_single_job()`, replace any negative integer on seed targets with `secrets.randbelow(2**53)` before submission and record the resolved seed in `parameters_expanded`.
- **Alternatives Considered:** Randomizing seeds in the React frontend before calling `/execute`.
- **Consequences:** Batch runs (`repeat_count > 1`) and API callers get fresh per-job random seeds consistently, with exact seeds logged for reproducibility.

---

## ADR-006: Stable React Card Identity via `paramUids`

- **Date:** 2026-12-11
- **Status:** Accepted
- **Context:** Using `key={p.key}` on parameter cards in `WorkflowStudioView.tsx` unmounted the card and collapsed the *Advanced* drawer on every keystroke while editing `Key`.
- **Decision:** Never key parameter cards by `p.key`. Maintain `paramUids` and `expandedAdvancedUids` in lockstep with `draftMeta.parameters`, and restrict drag-and-drop to the `GripVertical` handle.
- **Alternatives Considered:** Debouncing `p.key` edits.
- **Consequences:** Smooth inline `Key` editing without focus loss or drawer collapse.

---

## ADR-007: Schema `v2` (`key` / `role` / `target` / `widget`) and RunPod `patch_mode: "media_only"`

- **Date:** 2026-12-12
- **Status:** Accepted
- **Context:** In v1, `key` overloaded 4 responsibilities (form ID, legacy node address, UI trigger, runtime trigger), causing collisions when multiple `random_seed` or renamed prompt nodes existed. Free-text `target` editing in Studio also risked typos, and RunPod's `handler.py` always ran legacy `_patch()` heuristics even on graph-resolved custom workflows.
- **Decision:** Keep `key` strictly as the unique technical ID, introduce explicit `role` (`param_roles.py` / `paramRoles.ts`), make `target` read-only in Studio (editable only via the binding picker), and restrict Studio to `schema_version: 2` with idempotent v1→v2 auto-migration. For graph-resolved custom RunPod v2 workflows, send `patch_mode: "media_only"` (and optional `media_targets`) to `runpod-minimax-h3` (`workflow-v2` branch), skipping legacy `_patch()`.
- **Alternatives Considered:** Introducing a separate `id` field alongside `key`, or rewriting official v1 workflows to v2.
- **Consequences:** Eliminates key/role collisions, prevents accidental `target` corruption, and preserves 100% backward compatibility with official v1 RunPod workflows.

---

## ADR-008: Per-Job Pruning of Empty Media Nodes on Comfy Cloud (`_prune_nodes`)

- **Date:** 2026-12-12
- **Status:** Accepted
- **Context:** Workflows imported from Comfy.org often have `LoadImage` nodes pre-filled with server example filenames. Leaving a slot empty caused Comfy.org to silently use the template's default image.
- **Decision:** When an exposed media parameter (`node:<id>:<widget>`) is submitted empty on `provider == "comfy_cloud"`, record its `node_id` in `unfed_media_nodes` and prune the node (plus downstream nodes whose inputs become empty) on the in-memory job copy before media upload.
- **Alternatives Considered:** Clearing `LoadImage` filenames in the saved `.json` on import.
- **Consequences:** Omitted optional image slots are not substituted with template defaults, while the saved `.json` remains intact for future runs that use all slots.

---

## ADR-009: Preserving Subgraph Promoted Widgets and `ComfySwitchNode` Labels

- **Date:** 2026-12-12
- **Status:** Accepted
- **Context:** Promoted Subgraph UI controls (e.g., `custom_size` on `ComfySwitchNode.switch`, `refine_prompt`, `resolution`, `thinking`) lost their friendly labels during `ui_to_api` conversion and were excluded from Studio's recommended selection.
- **Decision:** Track promoted widgets via Subgraph inputs and `proxyWidgets` in `_ui_to_api_with_promoted()`, write the friendly label to `_meta.title` on `ComfySwitchNode`, and mark them `recommended = True` and `promoted = True` in `inspect_workflow()`.
- **Alternatives Considered:** Manually adding `ComfySwitchNode` widget names to `_RECOMMENDED_WIDGET_NAMES`.
- **Consequences:** Promoted Subgraph toggles appear with readable labels and are auto-selected in Studio.

---

## ADR-010: Best-Effort Remote Media Cleanup on Comfy Cloud After Confirmed Download

- **Date:** 2026-12-12
- **Status:** Accepted
- **Context:** Uploaded input assets and generated outputs accumulate on `cloud.comfy.org` storage. Deleting them prematurely risks data loss if download fails or ForgeHub restarts mid-job.
- **Decision:** Expose a `off` / `outputs` / `all` policy globally (`Settings.comfy_cloud_remote_cleanup`) and per workflow (`WorkflowMeta.remote_media_cleanup`), persisting `_remote_cleanup` and `_remote_input_asset_ids` in SQLite (`JobStore`). Execute `DELETE /api/v2/assets/{id}` in best-effort mode only after confirming local file write (`size > 0`), clearing `remote_url` and setting `remote_deleted = True`.
- **Alternatives Considered:** Deleting remote assets immediately after polling `succeeded`, or not persisting cleanup state across restarts.
- **Consequences:** Saves cloud storage and improves privacy without risking data loss or failing completed jobs.

---

## ADR-011: Ordered Multi-Target (`targets`) for Dynamic Images & Orphan `LoadImage` Pruning

- **Date:** 2026-12-12
- **Status:** Accepted
- **Context:** Multi-image workflows (e.g., 10-image `Qwen 2.1 Edit 2`) needed a single dynamic `images` form field, while disconnected `LoadImage` nodes (e.g., node `502`) could steal positional uploads or fail Comfy Cloud asset validation.
- **Decision:** Extend `WorkflowParameter` in schema v2 with `targets: list[str]` (ordered `"node:<id>:<widget>"` slots). Auto-group connected `LoadImage` nodes sharing a consumer in `inspect_workflow()` (sorted by numeric input suffix), and prune both unused trailing slots (`targets[len(vals):]`) and orphaned `LoadImage` nodes (`_connected_node_ids`) in `executor.py`.
- **Alternatives Considered:** Exposing 10 separate single-image parameters in the form.
- **Consequences:** Users can upload `1..N` images from one clean field; unused slots and orphan loaders are safely pruned per job, and `media_targets` stays compatible with RunPod `media_only`.

---

## ADR-012: Workflow Studio UX & Editing Safety

- **Date:** 2026-12-13
- **Status:** Accepted
- **Context:** Editing complex `.meta.json` files risked accidental data loss on tab/workflow switches or global shortcuts (`Ctrl+1..3`), and reordering cards could jump the viewport.
- **Decision:** Implement 3-pane synchronized selection with isolated smooth auto-scroll, `useLayoutEffect` viewport anchoring on `↑`/`↓` moves, before/after drag-and-drop insertion indicators, snapshot-based `isDirty` detection (`savedSnapshot`), `Revert` button with confirmation, unified 3-option leave guard (`guardUnsavedChanges` + `studioModeGuardRef` in `App.tsx` + `beforeunload`), in-memory Undo/Redo (30 states via `draftMetaRef`), and debounced `localStorage` crash-recovery drafts.
- **Alternatives Considered:** Tracking a manual `isDirty` boolean without snapshot comparison or recovery drafts.
- **Consequences:** Eliminates accidental edit loss and makes navigating between graph nodes, parameters, and live preview immediate.

---

## Field Findings & Lessons Learned (`cloud.comfy.org`)

| Tested Case | Observed Symptom | Root Cause | Applied Fix |
| :--- | :--- | :--- | :--- |
| **Minimax H3 T2I** | Subgraphs produced empty/incomplete graph; `aspect_ratio` didn't show rectangles | `ui_to_api` didn't flatten `definitions.subgraphs`; `aspect_ratio` depended on `key === "image_size"` | Recursive Subgraph flattening + automatic/explicit `widget: "aspect_ratio"` and `searchable_select` |
| **Qwen 2.1 T2I (Auth)** | Import worked, but `/execute` returned `401 Unauthorized` | v1 accepts `X-API-Key`, but v2 `/api/v2/jobs` requires `Authorization: Bearer <key>` | `auth_headers()` sends both `X-API-Key` and `Authorization: Bearer` |
| **Qwen 2.1 T2I (Payload)** | `422 invalid_workflow: 'prompt' field must be an object` | `openapi-v2.yaml` requires `{"workflow": ...}` on `POST /api/v2/jobs` (not `{"prompt": ...}`) | `submit_job` updated to `json={"workflow": prompt_graph}` |
| **Qwen 2.1 T2I (`TextGenerateV2`)** | `422 mtp: 20 is not a valid value` | `sampling_mode` is `COMFY_DYNAMICCOMBO_V3` with 7 sub-widgets in `widgets_values` | Recursive `COMFY_DYNAMICCOMBO_V3` consumption with `.` prefix |
| **Qwen 2.1 T2I (Ignored Prompt)** | Generated image ignored typed prompt | `459:474 (ComfySwitchNode)` with `switch=false` read `on_false`, lost in Subgraph conversion | Synthesize `PrimitiveStringMultiline` wired to `459:471.prompt` and `459:474.on_false` |
| **SeedVR2 7B Upscale** | `422 invalid_body: content_type is required and must be sent before the file field` | `POST /api/v2/assets` streams multipart and requires `content_type` + `file_path` **before** `file`, plus `core/ASSET` ref | Reordered `upload_asset` fields + `_build_comfy_asset_ref` emitting `core/ASSET` |
| **Qwen 2.1 Edit (Empty `images_2`)** | Submitting 1 image caused model to use Comfy.org's default 2nd-image shirt | Unfilled `LoadImage` (`475`) kept template's default asset in submitted graph | `unfed_media_nodes` + `_prune_nodes` remove empty loader and disconnect its inputs per job |
| **Qwen 2.1 Edit (`custom_size`)** | Subgraph `custom_size` toggle wasn't imported by Studio | `custom_size` became `ComfySwitchNode.switch`, outside `_RECOMMENDED_WIDGET_NAMES` and missing label | `_ui_to_api_with_promoted` propagates labels and marks promoted/`ComfySwitchNode` widgets `recommended` |
| **Qwen 2.1 Edit 2 (10 images + orphan `502`)** | Single `images` field (`max: 10`) only bound `470:image`, sent templates in others, failed on orphan `502` | Schema v2 only accepted 1 `target` and `executor.py` didn't prune excess `targets` or orphan `LoadImage` | Ordered `targets` in schema v2, semantic auto-grouping in `workflow_inspector.py`, and pruning of `targets[len(vals):]` + orphan `LoadImage` in `executor.py` |

---

## ADR-013: V1 → V2 Transpiler, Declarative V2 Primitives, and Sibling `runpod-forgehub` Worker

- **Date:** 2026-12-13
- **Status:** Accepted
- **Context:** Cloning official V1 RunPod workflows kept `prompt` and other legacy `target: "job"` parameters unbound in Workflow Studio's left panel, forcing fallback to `runpod-minimax-h3`'s legacy `_patch()` heuristics. Meanwhile, the long-term goal is a V2-only, model-agnostic RunPod worker (`runpod-forgehub` sibling repo) that still accepts re-imported upstream V1 workflows.
- **Decision:**
  1. Extend V2 `WorkflowParameter` (`invert`, `format`, `scale`, `json_field`, `json_splits`, `option_patches`, multi-target `targets` for any type) and `WorkflowMeta` (`bypass_group_overrides`) so ForgeHub resolves all graph edits before submission.
  2. Implement `workflow_v1_transpiler.py` (`transpile_v1_to_v2`) invoked on `clone_workflow` and `merge_meta_on_update`, converting 15/17 official ComfyUI RunPod workflows to V2-pure (`runpod_media_only_plan == True`) and flagging the 2 Director workflows (`MiniMaxH3-Director-Legacy`, `LTX25-Director`) as pending Phase B.
  3. Create `runpod-forgehub` as a clean sibling repository (V2-only `prompt_graph`, `MODEL_PROFILES`, `object_info` introspection) while keeping `runpod-minimax-h3` frozen as legacy.
- **Consequences:** Cloned RunPod workflows show `prompt` and all parameters bound in Workflow Studio's left panel, run in `V2 Pure (media_only)` mode, and remain compatible with upstream V1 updates.

---

## ADR-014: Phase B Director Timeline Compiler & Visual Storyboard Editor

- **Date:** 2026-12-13
- **Status:** Accepted
- **Context:** `MiniMaxH3-Director-Legacy` (`MiniMaxH3DirectorCS`) and `LTX25-Director` (`LTXDirector`) require procedural `timeline_data` JSON compilation, frame/second synchronization, and non-`LoadImage` media injection (base64 charsheet or per-scene keyframe filenames), which previously kept them out of V2 `media_only` execution.
- **Decision:**
  1. Add `director_config` to `WorkflowMeta` and implement `director_compiler.py` (`compile_director_params`) to build `timeline_data` and companion node widgets in ForgeHub before submission (using Prompt Assist when configured, with clean raw-text fallback).
  2. Update `workflow_v1_transpiler.py` so all 17/17 official ComfyUI RunPod workflows transpile to V2-pure (`runpod_media_only_plan == True`, 0 errors/warnings).
  3. Add `DirectorStoryboardEditor.tsx` to `RecipeForm.tsx` with a Visual/Raw toggle for scene-by-scene editing (add, reorder, delete, LTX per-scene duration and keyframes).
- **Consequences:** Director workflows run on V2-only workers (`runpod-forgehub`) without worker-side heuristics, and users get a dedicated visual storyboard editor.

---

## ADR-015: Exclude RunPod Public Endpoint Workflows from Workflow Studio

- **Date:** 2026-12-13
- **Status:** Accepted
- **Context:** RunPod Public Endpoint workflows (`public_endpoint: true`, e.g., `FluxDev-T2I.json`, `NanoBanana2-Edit.json`) use empty `{}` workflow stubs and fixed `target: "job"` contracts against RunPod's managed serverless endpoints (`https://api.runpod.ai/v2/<endpoint_id>`), with no ComfyUI graph or user Pod. Allowing them to be cloned or edited in Workflow Studio created misleading custom entries with no graph nodes to inspect or bind.
- **Decision:** Exclude `public_endpoint: true` workflows from Workflow Studio's header actions (`studioCloneToCustom`, `studioEditMeta`) and source lists (`officialRunpodWorkflows`, `customWorkflows`), and reject `public_endpoint` cloning/editing with `ValueError` (HTTP `400`) in `WorkflowCatalog.clone_workflow_with_report` and `WorkflowCatalog.update_custom_workflow`.
- **Alternatives Considered:** Keeping them visible in Studio as metadata-only forms.
- **Consequences:** Workflow Studio remains focused on graph-backed ComfyUI workflows (RunPod and Comfy Cloud), while Public Endpoint workflows stay read-only in the catalog.

---

## ADR-016: Explicit Configured RunPod Endpoint Precedence & Quick Endpoint Switcher

- **Date:** 2026-12-14
- **Status:** Accepted
- **Context:** `_resolve_endpoint_id(meta)` in `main.py` previously honored `SETTINGS.runpod_endpoint_id` before `meta.endpoint_name` only when `is_direct_url(...)` returned true (Pod URL). When a user configured a unified RunPod Serverless endpoint ID (e.g., `runpod-forgehub - serverless`) while also having another Serverless endpoint matching `meta.endpoint_name` (e.g., `MiniMax H3`) in the same RunPod account, jobs were silently routed to the name-matched endpoint instead of the user's explicit selection. Additionally, switching between active Pods and Serverless endpoints required opening Settings every time.
- **Decision:**
  1. In `_resolve_endpoint_id(meta)`, treat any non-empty `SETTINGS.runpod_endpoint_id` (both Pod URLs and Serverless IDs) as higher priority than `meta.endpoint_name`, preserving `provider == "comfy_cloud"` and pinned/public `meta.endpoint_id` above it, and keeping `meta.endpoint_name` lookup as fallback when `SETTINGS.runpod_endpoint_id` is empty.
  2. Replace the static bottom-left endpoint badge in `Sidebar`, `LibrarySidebar`, and `VideoEditorView` with a shared `EndpointSwitcher.tsx` component (injected from `App.tsx`) that displays the Pod/Serverless friendly name (with full ID/URL on hover), refreshes live RunPod endpoints on click, and auto-saves the selected endpoint (and its Network Volume S3 bucket/datacenter when present) via `PUT /settings`.
- **Alternatives Considered:** Keeping `meta.endpoint_name` higher priority than Serverless `SETTINGS.runpod_endpoint_id` or adding a separate "force override" checkbox in Settings.
- **Consequences:** Selecting any Pod or Serverless endpoint in Settings or the bottom-left switcher reliably routes all non-pinned RunPod workflows to that exact endpoint, and users can switch endpoints in two clicks from any main view.

---

## ADR-017: Separated Job Timing Breakdown & Historical SQLite Normalization

- **Date:** 2026-12-14
- **Status:** Accepted
- **Context:** `JobsHistoryDrawer.tsx` and `JobInspectorPanel.tsx` previously displayed only `elapsed_ms` (`delay_ms + execution_ms`) labeled as "Runtime"/"Execução", hiding how much time was spent waiting in the provider/Pod queue versus actual execution. Additionally, `executor.py` coerced `delay_ms = 0` to `NULL` via `delay_ms or None`, `_normalize_comfy_cloud_status` discarded Comfy Cloud v2 timestamps, and batch jobs (`repeat_count > 1`) did not track local batch queue wait (`batch_wait_ms`).
- **Decision:**
  1. Add `batch_wait_ms` to `JobRecord` and SQLite `jobs`, recorded at dispatch in `executor.py` (`0` for the first `max_in_flight` items, `submit_started_at - batch.created_at` for queued batch items).
  2. Preserve explicit `0ms` values in `_extract_timing_ms()` instead of coercing `0` to `None`, and parse Comfy Cloud v2 timestamps (`create_time`, `execution_start_time`, `execution_end_time` / ISO-8601) with a polling-transition fallback (`IN_QUEUE` → `IN_PROGRESS`).
  3. Run an idempotent SQLite migration (`timing_breakdown_migrated_v1`) on startup to normalize historical Pod jobs (`delay_ms = 0` where `elapsed_ms = execution_ms`), queue-cancelled jobs (`execution_ms = 0`), and historical `batch_wait_ms` from `batches.created_at`. Do **not** run an online API backfill for older Comfy Cloud jobs; display `DL` + `Total` gracefully when split data is unavailable.
  4. Render separated metrics via `JobTimingMetrics.tsx` (`Batch queue`, `Queue`, `Exec`, `DL`, `Total`), with `Total` summing the entire end-to-end process including `batch_wait_ms` and `download_ms`.
- **Alternatives Considered:** Keeping `Total` as `delay_ms + execution_ms` only (excluding download and batch wait), or running an online backfill against Comfy Cloud `/api/v2/jobs/{id}` for older records.
- **Consequences:** ~94% of completed historical non-legacy jobs immediately show separated queue and execution times, all new RunPod/Pod/Comfy Cloud/batch jobs record full end-to-end breakdowns, and legacy records degrade cleanly without fabricated numbers.

## ADR-018: Keep `runpod-forgehub` Strictly V2-Only and Handle V1 Testing/Adoption in ForgeHub
- **Date:** 2026-12-14
- **Status:** Accepted
- **Context:** Keeping up with new or updated V1 workflows from the upstream repository (`huchukato/ForgeHub`) created friction because `runpod-forgehub` is strictly V2-only (`prompt_graph` + `media_targets`), whereas mixing V1 and V2 workflows in the left sidebar caused visual clutter. Re-introducing legacy V1 `_patch()` heuristics into `runpod-forgehub` would re-couple the worker to model-specific logic.
- **Decision:**
  1. Keep `runpod-forgehub` strictly V2-only (and keep `runpod-minimax-h3` frozen as an extreme fallback only).
  2. Add a `All | V2 | V1` segmented filter, `Hide V1 migrated to V2` toggle, explicit `PE`/`Comfy`/`V2`/`V1` badges, and a compact favorites star toggle next to the search box in `Sidebar.tsx`.
  3. Support **ephemeral V1→V2 execution** in `ForgeHub` (`_get_endpoint_capabilities`, `GET /runpod/endpoint-capabilities`, and in-memory `transpile_v1_to_v2()` in `_submit_single_job()`) when targeting `v2_only` workers, without persisting clones to disk.
  4. Provide a standalone **V1 / Upstream GitHub Importer** (`workflow_diff.py`, `UpstreamV1ImportModal.tsx`) with structured graph/meta diffing and V2 derivative customization preservation (`merge_v2_customizations`).
- **Consequences:** `runpod-forgehub` remains clean and model-agnostic, V1 upstream workflows can be tested immediately on V2-only workers, and upstream updates can be selectively diffed and merged without traumatic full-repo merges.

---

## ADR-019: Upstream V1 Importer Compatibility (`seed`, Dot-JSON, Graphless Endpoints & `target: "ui"`)
- **Date:** 2026-12-15
- **Status:** Accepted
- **Context:** Importing recent upstream `huchukato/ForgeHub` workflows (`MiniMaxH3-Turbo-I2VA`, `FluxDev-T2I`, `Audiobook-TTS`, `Qwen3-TTS`, `Krea2-Turbo-Edit`/`T2I`, `QwenImage21-Turbo-Edit`/`T2I`) exposed edge cases in V1→V2 transpilation, graphless endpoint imports, stem-vs-ID matching, and `target: "ui"` handling.
- **Decision:**
  1. Map job-level `seed` and `<node>:<widget>.<field>` declaratively in `workflow_v1_transpiler.py`, and support nested/wildcard `json_field` paths (`_set_json_path`) and `mp_to_px` in `_apply_declarative_v2_params`.
  2. Treat `{}` + `.meta.json` as graphless endpoints limited to `save_v1` (while still rejecting UI-canvas JSON with HTTP 422).
  3. Recognize `target: "ui"` as UI-only across `workflow_inspector.py`, `param_roles.py`, `paramRoles.ts`, and `_split_parameters`.
  4. Match upstream list entries via `WorkflowCatalog.official_stem_to_id()`, and refresh both the upstream list and active diff preview on modal reopen while supporting a `Keep open to import more` workflow.
- **Consequences:** All upstream ComfyUI workflows (including `Krea2-Turbo-*` and `QwenImage21-Turbo-*`) transpile to 100% V2 Pure with 0 errors/warnings, graphless endpoints can be imported/replaced cleanly, and multi-workflow upstream syncs no longer show stale diffs.


---

## ADR-020: Persistent Left Activity Bar (`Ctrl+1..9`), Unified Left-Overlay Drawers & Safe `Ctrl+Alt+Enter` Execution

- **Date:** 2026-12-15
- **Status:** Accepted
- **Context:** The original `[P3] Vertical Right-Panel Mode Switcher Navigation` backlog item proposed moving `ModeSwitcher` to a right-hand bar, while `ModeSwitcher` was duplicated inside all 4 mode sidebars, `JobsHistoryDrawer` and `OutputsGallery` opened on the right over the main form, `EndpointSwitcher` was repeated across 3 sidebars (and missing in Workflow Studio), and `Ctrl+Enter` risked accidental job submission while editing multi-line prompts.
- **Decision:** Implement a persistent 52px VSCode-style **Left Activity Bar** (`ModeSwitcher.tsx`) at the root of `App.tsx` ordered `Ctrl+1..9` (`Workflows`, `Outputs`, `Job History`, `Prompt Assist`, `Video Editor` at top; `Wildcard Manager`, `Workflow Studio`, `Hide/Show Outputs`, `Settings` at bottom, keeping `Ctrl+,` as an alias for Settings). Unify `Outputs` and `Job History` (`JobsHistoryView.tsx`) between full-window 3-pane views and mutually-exclusive non-blocking left compact panels (`left-[52px]`, `OutputsGallery`, `JobsHistoryDrawer`, `ChatDrawer`). Move `EndpointSwitcher` into a global 28px bottom Status Bar, center the Workflows header execution controls, and require `Ctrl+Alt+Enter` (and `Ctrl+Alt++/-` for batch count) instead of `Ctrl+Enter`.
- **Alternatives Considered:** Placing the mode rail on the right panel; keeping `Ctrl+Enter` for execution; keeping `JobsHistoryDrawer` as a full-screen modal backdrop.
- **Consequences:** Maximizes vertical sidebar space, keeps the main workflow form unobstructed when inspecting Outputs/History/Prompt Assist, makes `EndpointSwitcher` available in all 5 modes, and prevents accidental job runs from textareas.

---

## ADR-021: Pluggable 4-Engine Prompt Translator with Token Protection

- **Date:** 2026-12-15
- **Status:** Accepted
- **Context:** Users authoring prompts in their native language need accurate English translations for diffusion/video models without corrupting ForgeHub syntax (`__wildcards__`, `<lora:...>`, `(weight:1.2)`). Embedding a logged-in Google Translate webview in Electron is blocked by Google's browser security checks and relies on fragile DOM scraping.
- **Decision:** Implement `forgehub_backend/translator.py` (`POST /translate`) with 4 selectable engines: `google_free` (zero-config NMT default), `google_cloud` (official v2 API with local monthly 500k char tracking), `gemini` (Google AI Studio with optional visual context), and `llm` (reusing ForgeHub's configured OpenAI-compatible LLM). Protect prompt tokens with `[[FHn]]` placeholders before translation and cache results in a 200-entry in-memory LRU cache.
- **Alternatives Considered:** Embedding a logged-in Electron `BrowserWindow` to `translate.google.com`.
- **Consequences:** Works out of the box with zero setup while allowing users to opt into personal Google Cloud/Gemini accounts or local/remote LLMs, preserving wildcards and weights reliably.

---

## ADR-022: Full-Screen 2-Area `translate` Workspace & Non-Intrusive `prompt_translation_json` Persistence

- **Date:** 2026-12-15
- **Status:** Accepted
- **Context:** Comparing long native/English prompts alongside reference images/videos in a modal felt cramped, and storing native prompt text inside workflow `parameters` would pollute ComfyUI/RunPod payloads.
- **Decision:** Expose `translate` as a full-screen Left Activity Bar mode (`PromptTranslatorView.tsx`) split into 2 large areas (Job Input Media & Thumbnails on the left, Bidirectional Translation on the right) that reuses the existing Outputs drawer for media selection. Persist `{ native_lang, native_prompt, english_prompt, provider }` in a dedicated `jobs.prompt_translation_json` SQLite column.
- **Alternatives Considered:** Keeping a 3-panel modal with an embedded Outputs picker; storing native prompts inside `parameters_json`.
- **Consequences:** Gives maximum screen real estate for media-assisted prompt writing, keeps workflow execution payloads clean, enables bilingual job history search, and restores both languages on `importJobToForm`.


---

## ADR-023: Top-Right Account Balances Bar with Best-Effort Comfy.org Conversion & Local Google Translate Quota

- **Date:** 2026-12-15
- **Status:** Accepted
- **Context:** Users running workflows across RunPod, Comfy.org, and Google Cloud Translate needed visibility into remaining funds/quotas without leaving the Workflows header. RunPod exposes `GET https://api.runpod.io/v2/billing/balance`, whereas Comfy.org has no public documented balance API (its internal `https://api.comfy.org/customers/balance` returns `effective_balance_cents` in US cents where `$1.00 = 211` credits) and Google Cloud Translation API v2 has no API-key balance endpoint.
- **Decision:** Add `GET /balances` (60s TTL cache, per-provider refresh `?force=true&provider=...`, invalidated on `PUT /settings`) and `AccountBalancesBar.tsx` in the Workflows header right-side:
  - **RunPod:** query REST v2 `/v2/billing/balance` with GraphQL `myself` fallback.
  - **Comfy.org:** best-effort query to `api.comfy.org/customers/balance` converting `effective_balance_cents` at `211 credits / $1.00 USD`, falling back to a direct external link pill to `https://platform.comfy.org` when unavailable.
  - **Google Translate:** display ForgeHub's local UTC monthly character counter against the 500k free tier (and estimated `$20 / 1M` overage cost) instead of requiring GCP Cloud Monitoring Service Account credentials.
- **Alternatives Considered:** Omitting Comfy.org and Google Translate completely; requiring a GCP Service Account JSON for Cloud Monitoring.
- **Consequences:** Gives immediate at-a-glance balance/quota visibility with zero extra credential setup and graceful degradation when upstream APIs are unavailable.

---

## ADR-024: Unified `Alt+<letter>` Left Activity Bar Shortcuts

- **Date:** 2026-12-15
- **Status:** Accepted
- **Context:** The Left Activity Bar mixed `Ctrl+1..9` / `Ctrl+,` with `Alt+T` (Prompt Translator), which was harder to remember by mode name and left `Alt+T` unwired in `App.tsx`.
- **Decision:** Remove all `Ctrl+1..9` and `Ctrl+,` bindings and unify every Left Activity Bar item under `Alt+<letter>` (`Alt+W/T/O/J/C/V/M/S/H/E`), matching with `!ctrlKey && !metaKey && altKey && !shiftKey` (using `e.code` + `e.key` fallback) so Windows `AltGr` (`ctrlKey=true`) and `Ctrl+Alt+Enter`/`+`/`-` execution shortcuts never collide.
- **Alternatives Considered:** Keeping `Ctrl+1..9` alongside `Alt+<letter>` aliases.
- **Consequences:** Consistent mnemonic shortcuts across all 10 sidebar items with zero legacy shortcut clutter.

---

## ADR-025: Migrate Official Workflows to `Qwen3.8-27B-Heretic-RVN-Q4_K_M` with Mandatory `keep_model_loaded: false`

- **Date:** 2026-12-17
- **Status:** Accepted
- **Context:** All 17 official ComfyUI workflows with built-in prompt enhancement hardcoded `GGUF: Qwen3.5-9B-The-Defiant-Fable-Uncnr-Heretic-NEO-MAX-Q6_K.gguf` (and `LTX25-Director.json` hardcoded the matching `LTXDirector` catalog key). In addition, 3 `MiniMaxH3-Turbo-*` workflows (`FL2VA`, `I2VA`, `T2VA`) had `keep_model_loaded: true`, which would keep a 27B GGUF (~17–19 GB VRAM) pinned in GPU memory during video diffusion.
- **Decision:** Standardize all 17 official workflows on `GGUF: Qwen3.8-27B-Heretic-RVN-Q4_K_M.gguf` (and `Qwen3.8-27B-Heretic-RVN-GGUF :: Qwen3.8-27B-Heretic-RVN-Q4_K_M.gguf` for `LTX25-Director.json`), set `keep_model_loaded: false` on every `QwenVL_Unified*` node, and enforce both invariants via `tests/test_qwenvl_workflows.py`.
- **Alternatives Considered:** Keeping `Qwen3.5-9B` in official workflows and relying only on external Prompt Assist; using `Q6_K` (~22 GB), which exceeds safe headroom on 24 GB GPUs.
- **Consequences:** Higher visual description fidelity and near-zero refusals across T2I, Edit, I2V, and Director workflows while remaining safe on 24 GB+ GPUs thanks to guaranteed post-enhance VRAM unload; requires the paired `runpod-forgehub` image (`feat/qwen38-27b-heretic-rvn`) with `patch_qwenvl_gguf_models.py` and updated `manifests/core.txt`.

---

## ADR-026: On-Demand QwenVL Image Description in Prompt Translator via Minimal V2 `prompt_graph`

- **Date:** 2026-12-17
- **Status:** Accepted
- **Context:** Users wanted to manually extract an English visual description of the image loaded in the Prompt Translator's **Job Input Media** panel using the RunPod worker's `Qwen3.8-27B-Heretic-RVN-Q4_K_M.gguf` model and insert/append it to the English prompt, without rebuilding or adding custom routes to `runpod-forgehub`.
- **Decision:** Implement `POST /translator/describe-image` (`describe_image_with_qwenvl` in `forgehub_backend/translator.py`) to dispatch a minimal 3-node V2 `prompt_graph` (`LoadImage` → `QwenVL_Unified` → `PixaromaShowText`) to the resolved RunPod Pod/Serverless worker using `RunPodClient.run()` + `wait_for_completion()`:
  1. Send the resized input image as raw base64 in `images` (matching `runpod-forgehub/handler.py`'s `_media_bytes`, which calls `base64.b64decode` directly without stripping `data:` URI prefixes).
  2. Probe `/object_info/QwenVL_Unified` (best-effort) to select `IMG › Detailed` (with empty custom `prompt` so the node's native captioning system prompt runs) and `GGUF: Qwen3.8-27B-Heretic-RVN-Q4_K_M.gguf`, always setting `keep_model_loaded: false` to free VRAM immediately after captioning.
  3. Extract `texts["Final prompt"]`, strip `<think>`/outer quotes, and on the frontend (`PromptTranslatorView.tsx`) populate `englishText` if empty or append with `\n\n` if text already exists, strictly on manual button click.
- **Alternatives Considered:** Adding a dedicated `action: "describe_image"` route in `runpod-forgehub/handler.py`; using `/runsync` (rejected because cold Serverless starts loading a 15.4 GB GGUF can exceed the 90s sync timeout).
- **Consequences:** Works immediately against both RunPod Pods and Serverless endpoints with zero worker changes, inherits `_preflight_validate` model/node checks automatically, and keeps VRAM free for subsequent generation jobs.

---

## ADR-027: Relocate `AccountBalancesBar` from Workflows Header to Global Status Bar

- **Date:** 2026-12-17
- **Status:** Accepted
- **Context:** Displaying RunPod USD balance, Comfy.org credits, and Google Cloud Translate monthly usage in the Workflows top-right header (`App.tsx`) tied balance visibility to the Workflows view and crowded the header alongside `workflow.price_hint` and centered execution controls.
- **Decision:** Add a `compact` prop (`h-5`, `px-2`, `border-l` separator) to `AccountBalancesBar.tsx` and move it from the Workflows `<header>` to the global 28px bottom Status Bar (`<footer>`) immediately to the right of `EndpointSwitcher`, keeping `workflow.price_hint` in the Workflows header.
- **Alternatives Considered:** Keeping `AccountBalancesBar` in the Workflows header or duplicating it across mode headers.
- **Consequences:** Makes account balances and quota refresh controls persistently visible across all ForgeHub modes (Workflows, Translator, Outputs, History, Studio, Editor) while decluttering the Workflows header.

## ADR-028: Explicit Directional Translation Controls, Isolated Playground & Safe LLM Vision Fallback
- **Status:** Accepted (2026-12-19)
- **Context:** Auto-translate introduced latency on Gemini/LLM providers, while a single `Translate now` button tied to focus-driven `activeSide` risked overwriting the wrong side. Users also needed to persist provider/Gemini model defaults directly from the translator, test small phrases without disturbing the main prompt, and avoid hard errors when `Use selected image as visual context` is checked with a text-only OpenAI-compatible LLM.
- **Decision:**
  1. Replace `Auto-translate` and `Translate now` with two explicit directional buttons (`Native → English` and `English → Native`) decorated with the translation icon, and make `Describe (QwenVL)` update only the English panel.
  2. Add an inline Gemini model selector (when `provider === "gemini"`) and an explicit **Save as default** button that calls `PUT /settings` (`translator_provider`, `translator_gemini_model`).
  3. Add a collapsible, state-isolated **Translation Playground** below the main panels with its own directional buttons, `Clear`, `Copy`, and `Insert into main` actions.
  4. Keep `Use selected image as visual context` for `gemini` and `llm` (when an image is selected) and add automatic text-only retry + `warning` in `_translate_llm` on HTTP `400`/`415`/`422`, plus Gemini model-aware LRU caching.
- **Consequences:** Eliminates accidental reverse-overwrites and unnecessary API calls, enables safe snippet testing and 1-click default persistence, and prevents vision-unsupported LLMs from breaking translation.

---

## ADR-029: Selective Upstream Porting (`huchukato/ForgeHub`) & Deferral of Layered Image Editor

- **Date:** 2026-12-19
- **Status:** Accepted
- **Context:** Between `970a4fa` (2026-12-02) and `af005aa` (`v0.4.1`), upstream `huchukato/ForgeHub` accumulated 87 commits while this personal fork accumulated 71 commits across Workflow Studio V2, Comfy Cloud, Media Library FTS5, Video Editor, and Job History. A direct `git merge` would cause extensive conflicts across `App.tsx`, `RecipeForm.tsx`, `main.py`, `executor.py`, and `.meta.json` schemas.
- **Decision:** Adopt a **selective, surgical port** strategy instead of merging upstream history. Port only high-value, low-risk fixes and UX improvements (Tier 1: dedicated-endpoint 422 fix, `OutputLightbox` cost chip, `zip:build` multi-select ZIP download, `RecipeForm` toggle/spinner fixes, RunPod credential links). **Defer** the upstream `v0.4.0` Layered Image Editor (~3,350 lines) because it introduces heavy Python dependencies (`rembg`/`onnxruntime`), hardcodes `qwen21-turbo` for generative fill, lacks Media Library FTS5 indexing on `/outputs/save`, and expands `BUSL-1.1` code surface while current priorities focus on RunPod Control and Global Volumes.
- **Consequences:** Core fork architecture (Workflow Studio V2, Media Library, Companion workspace) remains clean and conflict-free; Tier 2 upstream features (`LoraPanel` + Civitai API key, Layered Image Editor) can be evaluated independently later.

---

## ADR-030: Unified MiniMax H3 Two-Pass V2 (R2VA + FL2VA) via Chained `MiniMaxH3AddGuide`

- **Date:** 2026-12-19
- **Status:** Accepted
- **Context:** `MiniMaxH3-TwoPass-R2VA.json` only supported Start Frame (`frame_idx: 0`), while `MiniMaxH3-Turbo-FL2VA.json` used `MiniMaxH3ImageToVideo` (which binds `positive` and `latent` to a single resolution, forcing two Qwen3-VL 32B encodes in a Two-Pass pipeline).
- **Decision:** Create `MiniMaxH3-TwoPass-V2.json` / `.meta.json` (`id: mmh3-twopass-v2`) by chaining a second `MiniMaxH3AddGuide` (`frame_idx: -1` for Last Frame) after the Start Frame guide in both Pass 1 (`30 -> 32 -> 40 -> 33`) and Pass 2 (`30 -> 42 -> 47 -> 43`), keeping `"positive"` as the first link input so `_bypass_nodes` rewires all 4 `(start_frame, end_frame)` combinations transitively. Keep R2VA reference slots optional without a separate toggle via `patch_mode: "media_only"` + `_prune_unfed_loaders`.
- **Alternatives Considered:** Replacing node `30` with two `MiniMaxH3ImageToVideo` instances (doubles 32B text encoding cost) or adding a separate `enable_r2va` toggle.
- **Consequences:** One unified Two-Pass workflow supports T2VA, R2VA, I2VA, FL2VA, Last Frame only, and Hybrid (R2VA + FL2VA) with single-pass Qwen3-VL encoding.

---

## ADR-031: Interactive Workflow Markdown Guides via Sidecar `.md` and Safe GFM Rendering

- **Date:** 2026-12-19
- **Status:** Accepted
- **Context:** Complex workflows (such as `MiniMax H3 Two-Pass R2VA` and `V2`) have non-obvious prompting rules (`<Picture 1>`, avoiding static descriptions in FL2VA) and parameter combinations.
- **Decision:** Support sidecar `<stem>.md` (with language fallback `.<lang>.md` / `.pt-br.md`) plus optional `doc_file` in `WorkflowMeta` (bundling `../docs` in Electron `extraResources`). Expose a lightweight `has_doc` flag on `WorkflowMeta` and serve content on demand via `GET /workflows/{workflow_id}/doc` with path-traversal protection. Render safely in `WorkflowDocDrawer.tsx` using `react-markdown` + `remark-gfm` (no `dangerouslySetInnerHTML`), adding interactive `prompt` (Copy / Use in Prompt) and `forgehub-preset` (1-click Apply Recipe) blocks, a resizable pinned/overlay drawer (`forgehub.docWidth`, `forgehub.docPinned`), and a retractable `WORKFLOWS` sidebar (`Ctrl+B`).
- **Alternatives Considered:** Embedding long HTML/Markdown strings directly in `.meta.json` or opening external browser links.
- **Consequences:** Keeps `GET /workflows` payloads small, works offline in packaged Electron builds, and turns workflow documentation into an active form-filling assistant.

---

## ADR-032: Hybrid Multi-Slot Output Picker (Pull + Push), Portal Target Menu & Multi-Image DnD Reordering

- **Date:** 2026-12-19
- **Status:** Accepted
- **Context:** `App.tsx` previously resolved media inputs with `.find()`, trapping all output and video-frame selections on the first parameter in multi-slot workflows (`MiniMaxH3-TwoPass-V2`, `MiniMaxH3-TwoPass-R2VA`, `LTX25-Director`). Additionally, `overflow-hidden` gallery cards clipped inline target popovers, and multi-image drag-and-drop lacked a clear before/after insertion cue.
- **Decision:** Implement a hybrid Pull + Push architecture over `useAsInput(file, remoteUrl?, targetOverride?)`:
  1. **Pull:** Dual **Disk | Outputs** tile in `RecipeForm` (plus **Outputs** button on `video`/`audio` and per-scene keyframe picking in `DirectorStoryboardEditor`), opening `OutputsGallery`/`OutputsLibraryView` in *Picking Mode* (images select directly; videos open `OutputLightbox` for frame capture). Card clicks open a Continue/Finish modal when `max > 1 && newCount < max`, while card `ImageDown` passes `skipContinueModal: true` for uninterrupted continuous selection until `max` is reached.
  2. **Push:** Portal-rendered `InputTargetMenu` (`createPortal` to `document.body` with viewport clamping) when a workflow has multiple compatible fields, preserving 1-click direct routing for single-slot workflows.
  3. **DnD Reorder:** Multi-image thumbnails in `RecipeForm` use a `before`/`after` vertical insertion bar and `application/x-forgehub-slot-reorder` MIME isolation.
- **Alternatives Considered:** Push-only dropdowns, Pull-only picker, or a standalone duplicate picker modal.
- **Consequences:** Reuses existing gallery search/filters and `OutputLightbox` video frame capture with zero duplication, avoids card clipping, and keeps slot reordering isolated from OS file drops.

---

## ADR-033: Full-Duration Real-Time Live Preview via Multi-Sampler KJNodes Injection, Audio Auto-Wiring & Magic-Byte Guards

- **Date:** 2026-12-19
- **Status:** Accepted
- **Context:** In Two-Pass video workflows (`MiniMaxH3-TwoPass-R2VA` / `V2`), wiring `ModelPreviewOverrideKJ` only to the first sampler with `preview_frames=24, preview_fps=12` capped animated previews at 2 seconds and broke Pass 2 when un-overridden binary/non-media WS frames overwrote `latest.mp4` or left stale `latest.mp4` files shadowing subsequent `latest.webp` previews. In addition, `<video key={seq}>` remounted from `0:00` on every step update, cutting off 15-second clips mid-playback.
- **Decision:**
  1. **Worker (`runpod-forgehub/handler.py`):** Wire all sampler model holders in `auto` mode (sharing one `ModelPreviewOverrideKJ` node per distinct model link), default `preview_frames=240`, auto-wire `audio_vae` (`VAEDecodeAudio`) and LTX `taeltx2_3` `vae`, calibrate real-time `preview_fps` (`7` for H3, `16`/`3` for LTX, `6` for 4× temporal VAEs), ignore Pass 2 `step=0` noise frames when `seq > 0`, and validate `_has_valid_media_magic()` on binary WS frames.
  2. **Backend (`ForgeHub` `files.py`, `executor.py`):** Validate `has_valid_media_magic()` before persisting previews, remove stale `latest.*` files of other extensions on write, and resolve `find_latest_preview()` by `st_mtime_ns`.
  3. **Frontend (`ForgeHub` `JobsHistoryView.tsx`, `LivePreviewModal.tsx`, `App.tsx`):** Scale low-res latent previews to fill the stage (`h-full w-full object-contain`), preserve `<video>` `currentTime` and `muted` state across `seq` updates, and place the per-generation `Live Preview` switch directly beside the sticky header `Execute` button.
- **Consequences:** Previews cover the full real-time clip duration (with synced audio on AV passes) without resetting playback every step or breaking across Two-Pass transitions.


## ADR-034: Dual-Storage RunPod S3 Offload Modes, Post-Download SigV4 Cleanup & Manifest Alignment Guard
- **Date:** 2026-12-21
- **Status:** Accepted
- **Context:** RunPod Global Volumes lack native S3 API support, and switching endpoints in `EndpointSwitcher` previously overwrote `runpod_s3_bucket` / `runpod_s3_datacenter`. Users needed a way to pair a read-only Global Volume (models) with either a dedicated small (10 GB) S3-capable RunPod Network Volume or Cloudflare R2 without manual `.env` edits, while keeping catalog workflows strictly aligned with lean `runpod-forgehub` manifests.
- **Decision:**
  1. Introduce `runpod_s3_mode` (`auto`, `runpod_volume`, `cloudflare_r2`, `off`), `runpod_s3_endpoint`, `runpod_s3_region`, and `runpod_s3_cleanup_after_download` in `config.py`, `main.py`, and `SettingsDialog.tsx`, with `POST /settings/s3/test` (`probe_s3_connection`) and `EndpointSwitcher` preserving custom S3 settings when mode is not `auto`.
  2. Delete remote S3 output objects via SigV4 `DELETE` (`delete_s3_object`) immediately after local download confirmation in `executor.py`.
  3. Enforce catalog alignment with `tests/test_workflow_manifest_alignment.py` and keep `QwenVL_Unified.style_tag` populated across all RunPod workflows.
- **Consequences:** ForgeHub supports single-provider RunPod Serverless + Global Volume deployments as well as optional Cloudflare R2, with automated regression checks against manifest drift.

---

## ADR-035: RunPod Control Center v2 — REST API v2 Catalog, Unified Compute Modal & Auto-Terminating Storage Populate
- **Date:** 2026-12-22
- **Status:** Accepted
- **Context:** The original RunPod Control Center split Pod and Serverless creation across two basic modals with hardcoded GPU strings, manual volume IDs, free-text `MODEL_PROFILES`, and missing Serverless `image` fields. Additionally, GraphQL `gpuTypes` returned `401` on REST v2 API keys, `create_network_volume` sent legacy keys (`dataCenterId`/`storageTier`) rejected by RunPod REST v2 (`additionalProperties: false`), the Logs tab silently ignored Serverless endpoints, and model population required manual Pod management.
- **Decision:**
  1. Standardize hardware, datacenter, volume, and worker log queries on **RunPod REST API v2** (`/v2/catalog/gpus?include=AVAILABILITY`, `/v2/catalog/cpus`, `/v2/catalog/datacenters`, `/v2/network-volumes`, `/v2/global-volumes`, `/v2/pods/{id}/logs`, `/v2/serverless/{id}/workers/{workerId}/logs`), using `dataCenter` and `type` on volume creation and keeping GraphQL strictly read-only fallback for balance.
  2. Replace separate modals with a unified `CreateComputeModal.tsx` driven by live Docker Hub tags (`marcoscmonteiro/runpod-forgehub:runpod-forgehub-v*`), dynamic Serverless GPU pools (Latest/Previous generation + Worker priority ordering), and an auto-terminating **Populate Storage** preset monitored in ForgeHub backend (`POST /runpod/storage/populate`) with optional `update-models.sh` flags (`--missing-only`, `--dry-run`, `--prune-models`, `--clean-cache`).
  3. Move model maintenance out of the Logs tab into Populate Storage, add a Pod/Serverless target + worker selector to Logs, and add safe **Extend / Rename / Delete** for Network Volumes, Global Volumes, Pods, and Serverless endpoints (in-use checks + `confirm_name` guards).
  4. Codify the 4-locale English-default i18n requirement in `.agents/rules/i18n-policy.md`.
- **Consequences:** Eliminates GraphQL write/catalog key requirements, prevents accidental idle CPU Pod billing during model downloads, surfaces accurate regional GPU availability/pricing, and provides full RunPod resource lifecycle control inside ForgeHub.

---

## ADR-036: Native Electron `webContents.setZoomFactor` for Desktop UI Zoom

- **Date:** 2026-12-23
- **Status:** Accepted
- **Context:** Desktop users needed adjustable UI scaling with keyboard/wheel shortcuts and persistent zoom across restarts, without distorting modal overlays, tooltips, or drag-and-drop coordinates.
- **Decision:** Implement zoom in Electron (`forgehub-app/electron/main.ts` + `preload.ts`) using `webContents.setZoomFactor` (`0.5`–`2.0`, `0.1` step) via IPC (`zoom:get`, `zoom:set`, `zoom:step`, `zoom:reset`, `zoom-changed`), `before-input-event` shortcuts (`Ctrl/Cmd +`/`-`/`0`, including numpad), `Ctrl/Cmd + Wheel` in `App.tsx`, and `localStorage` persistence (`iviai.uiZoom`). Render compact `-` / `100%` / `+` Status Bar controls only when `window.forgehub?.setZoom` is present, keeping browser mode reliant on native browser zoom.
- **Alternatives Considered:** CSS `zoom` or `transform: scale(...)` on the root container (breaks layout coordinate math for popovers, portals, and drag-and-drop); rendering custom zoom buttons in browser mode.
- **Consequences:** Layout, portals, and pointer coordinates scale accurately in Electron; browser users retain standard browser zoom behavior without redundant UI controls.

---

## ADR-037: Hide Native Application Menu Bar Only on Windows and Linux

- **Date:** 2026-12-23
- **Status:** Accepted
- **Context:** Windows and Linux desktop builds displayed an unused native Electron application menu bar above the custom UI header, wasting vertical space, whereas removing the menu bar on macOS breaks standard system Edit/clipboard and app menu behavior.
- **Decision:** When `process.platform !== "darwin"`, configure `autoHideMenuBar: true`, `Menu.setApplicationMenu(null)`, and `win.setMenuBarVisibility(false)` in `forgehub-app/electron/main.ts`, and re-bind `F11` (fullscreen), `F12` / `Ctrl+Shift+I` (DevTools), and `F5`/`Ctrl+R` (reload in dev) via `before-input-event`. Keep the native menu bar untouched on macOS.
- **Alternatives Considered:** Setting `Menu.setApplicationMenu(null)` unconditionally across all platforms.
- **Consequences:** Reclaims vertical screen space on Windows/Linux with zero loss of developer/fullscreen shortcuts, while preserving native macOS menu bar ergonomics.

---

## ADR-038: Replace `numpy` with Python Stdlib `random.Random` in `wildcards.py`

- **Date:** 2026-12-23
- **Status:** Accepted
- **Context:** `numpy` (`>=1.26.0`) added ~26.3 MB uncompressed to PyInstaller `backend-dist` bundles even though it was only imported in `forgehub_backend/wildcards.py` for seeded RNG (`default_rng`), weighted sampling without replacement, and integer range selection.
- **Decision:** Replace `numpy` usage in `forgehub_backend/wildcards.py` with Python stdlib `random.Random` (implementing weighted sampling without replacement directly), drop `numpy>=1.26.0` from `pyproject.toml`, and add `--exclude-module numpy` to PyInstaller build scripts/spec.
- **Alternatives Considered:** Keeping `numpy` bundled in desktop installers.
- **Consequences:** Removes ~26.3 MB uncompressed from `backend-dist` and speeds up PyInstaller packaging with deterministic seeded wildcard behavior preserved (`tests/test_wildcards.py`).

---

## ADR-039: On-Demand Static FFmpeg Download Cached in `default_data_dir/bin`

- **Date:** 2026-12-23
- **Status:** Accepted
- **Context:** Bundling `imageio-ffmpeg` in PyInstaller `backend-dist` added ~100.5 MB uncompressed to every desktop build, even though FFmpeg is only needed for local video editing, metadata probing, and thumbnail extraction.
- **Decision:** Remove `imageio-ffmpeg` from `pyproject.toml` and PyInstaller builds (`--exclude-module imageio_ffmpeg`). Add `forgehub_backend/ffmpeg_manager.py` to resolve FFmpeg in order: `IVIAI_FFMPEG_BIN`/`FORGEHUB_FFMPEG_BIN` → system `PATH` & common paths → `SETTINGS.default_data_dir / "bin"` → optional dev `imageio_ffmpeg` → thread-safe on-demand download of static gzipped binaries from `eugeneware/ffmpeg-static` (`b6.1.1`) using `certifi` SSL context, atomic replace, and a 5-minute failure cooldown (toggleable via `IVIAI_FFMPEG_AUTO_DOWNLOAD=0`). Cache in `default_data_dir/bin` rather than a custom `data_dir` so binaries remain fast and executable even when media storage lives on a network share.
- **Alternatives Considered:** Continuing to bundle `imageio-ffmpeg` in every installer; caching downloaded binaries inside user-configured `data_dir`; requiring manual user FFmpeg installation.
- **Consequences:** Saves ~100.5 MB uncompressed in `backend-dist` while preserving zero-config out-of-the-box video editor and thumbnail support; first video operation without a system FFmpeg requires internet access (unless `IVIAI_FFMPEG_BIN` is set).

---

## ADR-040: Standalone Browser + System Tray Executable Replacing Bundled Electron

- **Date:** 2026-12-23
- **Status:** Accepted
- **Context:** Even after removing `numpy` (~26.3 MB) and `imageio-ffmpeg` (~100.5 MB), bundling Electron (Chromium + Node.js) kept the Windows portable executable near ~90–100 MB and slowed local packaging via `electron-builder`. Meanwhile, the FastAPI backend already served the built frontend (`StaticFiles`), and desktop workstations always have one or more browsers installed (often with user-preferred profiles or incognito workflows).
- **Decision:** Package IVIAI Studio as a standalone PyInstaller executable (`packaging/backend_entry.py` → `forgehub_backend/launcher.py`, `iviai-studio-build.ps1`) that bundles Python backend + `frontend/dist` + `workflows`/`wildcards`/`docs`/`icons` without Electron:
  1. Replace remaining Electron-only IPC helpers with loopback-only endpoints (`forgehub_backend/desktop_native.py`: `GET /system/update-check`, `POST /system/select-directory`, `POST /system/open-path`) protected by `require_local_request` (loopback IP + `Origin` validation) and wire browser fallbacks in the frontend (alongside browser CSS `zoom` for Status Bar zoom controls).
  2. Manage server lifecycle via a lightweight `pystray` (49 KB) System Tray icon (*Open IVIAI Studio*, *Open Data Folder*, *Open Logs*, *Quit*), `--noconsole` log redirection, and single-instance detection (`127.0.0.1:8484/wildcards`).
  3. Support configurable browser launching (`browser_mode`: `default`, `app` via Chromium `--app={url}`, `custom` executable + CLI args with `{url}` placeholder, or `none`) in `settings.json`, UI Settings, env vars, and CLI flags.
- **Alternatives Considered:** Keeping Electron; migrating the desktop shell to Tauri (Rust).
- **Consequences:** Shrinks the portable Windows `.exe` from **148.8 MB** to **28.6 MB** (~80.8% reduction), cuts clean build time to ~44s (~34s incremental with `-SkipFrontend`), lowers RAM usage, and enables custom browser profiles/incognito/app-mode launches while keeping legacy Electron sidecar mode backward-compatible (`FORGEHUB_FRONTEND_DIR=""`).

---

## ADR-041: Streamlined 2-Step Onboarding Wizard Redirecting to RunPod Control Center

- **Date:** 2026-12-23
- **Status:** Accepted
- **Context:** The original 5-step `OnboardingWizard` walked new users through external RunPod web console instructions (creating a Network Volume, deploying Serverless workers from RunPod Hub, and manually attaching volumes), which became obsolete once the unified **RunPod Control Center** (`RunpodControlCenterView.tsx`) gained full volume, pod, and serverless provisioning inside IVIAI.
- **Decision:** Reduce `OnboardingWizard.tsx` to 2 steps (**1. Language** → **2. RunPod API key**). On saving the API key, close the wizard, switch directly to `appMode = "runpod"` (RunPod Control Center), and refresh the RunPod account balance; clicking *Skip* closes the wizard without switching modes.
- **Alternatives Considered:** Keeping external console links in steps 3–5 alongside RunPod Control Center.
- **Consequences:** Faster first-run experience that guides users immediately into IVIAI's native RunPod provisioning UI.

---

## ADR-042: Win32 COM `IFileOpenDialog` with `WS_EX_TOPMOST` Owner for Windows Folder Picking

- **Date:** 2026-12-23
- **Status:** Accepted
- **Context:** When launched from the `--noconsole` System Tray executable, spawning `powershell.exe` with `FolderBrowserDialog` and no owner window caused Windows Foreground Lock to open the dialog behind the active browser window, and used the legacy tree-style picker.
- **Decision:** Implement `_select_directory_win32_com` in `forgehub_backend/desktop_native.py` using native Win32 COM `IFileOpenDialog` (`FOS_PICKFOLDERS | FOS_FORCEFILESYSTEM | FOS_NOCHANGEDIR`) via `ctypes` on a dedicated STA thread, owned by an invisible `WS_EX_TOPMOST | WS_EX_TOOLWINDOW` window positioned at the center of `GetForegroundWindow()`, with a PowerShell `Form(TopMost=$true)` fallback.
- **Alternatives Considered:** PowerShell-only `TopMost` owner (slower, legacy tree UI); custom React directory browser modal (`/system/list-dirs`).
- **Consequences:** Instantaneous modern Windows 10/11 folder picker that reliably opens in front of the browser in standalone `--noconsole` builds with zero extra dependencies.

---

## ADR-043: Offline In-App Legal Notices via Vite `?raw` Imports & Settings `about` Tab

- **Date:** 2026-12-23
- **Status:** Accepted
- **Context:** Complying with BSL 1.1 (*"conspicuously display this License on each original or modified copy"*) and preparing for Microsoft Store MSIX submission requires displaying `LICENSE` and `NOTICE` directly inside the distributed application without relying on external GitHub links.
- **Decision:** Allow parent directory reads in `forgehub-app/vite.config.mts` (`server.fs.allow: [".."]`) and import `LICENSE?raw` and `NOTICE?raw` into `SettingsDialog.tsx` under a new `about` (*About & License*) tab (displaying copyright/homepage, upstream `ForgeHub` GitHub attribution, and full-text copyable tabs), linked from a Status Bar `v0.2.11 • BSL 1.1` button (`App.tsx`) and `OnboardingWizard.tsx` footer.
- **Alternatives Considered:** Serving `LICENSE`/`NOTICE` via a backend HTTP endpoint with extra PyInstaller `--add-data` rules; linking only to GitHub.
- **Consequences:** Single source of truth, works 100% offline in both browser and standalone builds, and satisfies in-app license visibility for Store review.

---

## ADR-044: CPU-Only Volume Population, Read-Only GPU Enforcement & Offline Workflow Preflight

- **Date:** 2026-12-23
- **Status:** Accepted
- **Context:** Downloading ~100 GB of models on GPU Pods or Serverless workers wastes `$3–$4/h` of GPU time, mixes maintenance concerns into Compute creation, and leaves operators without visibility into which model profiles exist on a volume without waking cold Serverless workers (`workers.min = 0`).
- **Decision:**
  1. Enforce `VOLUME_READ_ONLY=true` and `VOLUME_AUTOPOPULATE=false` on all GPU Pods and Serverless endpoints created from IVIAI Studio, removing `MODEL_PROFILES` and `VOLUME_READ_ONLY` toggles from the Compute creation view.
  2. Perform all storage population/maintenance exclusively via lightweight RunPod CPU Pods (`runpod/base` fetched from `GET /v2/catalog/templates?source=official&category=CPU&products=POD`) running `update-models.sh` from the **Volumes e Storage** tab.
  3. Record successfully populated profiles per volume via local cache (`volume_profiles.json`) and best-effort RunPod native volume tags (`iviai:<profile>` via `/v2/tags`), and use them in `POST /workflows/{id}/preflight` alongside local `manifests/*.txt` to warn about missing profiles/models with zero GPU cold start.
- **Alternatives Considered:** Querying Serverless `/object_info` on-the-fly before submission (rejected because it triggers expensive GPU cold starts); encoding profiles only in volume names (rejected as fragile on rename).
- **Consequences:** Cleaner GPU creation UX, dramatically lower storage-loading cost, and instant pre-submission warnings for missing model profiles without waking idle Serverless endpoints.

---

## ADR-045: Full-Page Control Center Views, Per-Serverless Config & Strict RunPod REST v2 Normalization

- **Date:** 2026-12-23
- **Status:** Accepted
- **Context:** The fixed-height modal wizard (`CreateComputeModal`) suffered from double-scroll clipping under high UI zoom and duplicated volume creation from the Volumes tab; meanwhile, remote Serverless scaling/timeout controls lived inside Settings (limited to the single active endpoint) and legacy v1 payload fields caused HTTP 400/422 errors against RunPod REST API v2 (`unevaluatedProperties: false`).
- **Decision:**
  1. Convert Compute creation into a full-page 2-column sub-tab (`tab === "create"`) preserving form draft across `create ↔ volumes`, and move per-Serverless remote configuration (`workers`, `idleTimeout`, `executionTimeout`, `scalerType`/`scalerValue`, queue purge) into inline panels on **RunPod Control Center → Compute** (keeping only local `batch_concurrency` in Settings).
  2. Normalize all Pod and Serverless creation payloads in `runpod_client.py` to RunPod REST v2 (`image`, `cpu`/`gpu` with `minCudaVersion: "13.0"` for `iviai-server`, `disk` defaulting to `30` GB GPU / `10` GB CPU, `/workspace` mount path for Pods, `mounts.global` for Global Volumes, `flashboot: "FLASHBOOT"|"OFF"`, auto-injected `POD_API_KEY`, `S3_*`, `HF_TOKEN`, `GITHUB_TOKEN`, and `registry`).
## ADR-046: Per-Datacenter CPU Availability, GPU Fallback Volume Population & Top Financial Runway Bar

- **Date:** 2026-12-24
- **Status:** Accepted
- **Context:** Not all RunPod datacenters offer CPU pods (or CPU stock fluctuates to `NONE`), yet operators still need to create regional Network Volumes in datacenters with desirable GPU capacity; additionally, operators need continuous visibility into RunPod balance, active burn rate, and remaining runway while operating the Control Center. Meanwhile, RunPod's public REST v2 and legacy GraphQL APIs do not expose prepaid credit deposit/top-up history.
- **Decision:**
  1. Query per-datacenter CPU availability (`GET /v2/catalog/cpus?include=AVAILABILITY&product=POD`) and display `GPUs`/`CPUs` tabs + non-blocking no-CPU warnings during Network Volume creation (instead of hard-blocking volume creation).
  2. Support an auto-terminating **GPU fallback** mode exclusively in the **Populate Volume** flow (`start_storage_populate` with `computeType: "GPU"`, lightweight Ubuntu image, `disk: 10`, and dynamic profile-size time/cost estimation at ~1.5 min boot + ~9 GB/min), keeping inference GPU Pods and Serverless endpoints strictly read-only (`VOLUME_READ_ONLY=true` per ADR-044).
  3. Display a persistent top financial summary bar across all RunPod Control Center tabs showing balance, active burn rate (running Pods, Serverless `workersMin > 0`, regional Network Volumes, Global Volumes), estimated runway with `< 7d` amber warning and `< 24h` red critical alert, and storage-only runway.
## ADR-047: Dedicated RunPod Control Center Settings Tab, Auto-Sized Volumes & Endpoint Lifecycle Guards

- **Date:** 2026-12-24
- **Status:** Accepted
- **Context:** RunPod connection/S3 settings and Control Center provisioning defaults were mixed together in a single Settings tab while many Pod/Serverless defaults (Container Disk, CUDA floor, datacenter, Serverless timeouts/workers, low-balance warning days) were hardcoded; additionally, terminating the last active Pod/Serverless left a stale URL cached in `runpod_endpoint_id`, causing Workflows to display `"still preparing (Pod offline)"`.
- **Decision:**
  1. Introduce a dedicated **`RunPod Control Center`** Settings tab (`runpod_control`) persisting `runpod_default_container_disk_gb` (default `15 GB`, since RunPod's Container Disk holds only the runtime writable layer), `runpod_default_min_cuda` (`13.0`), `runpod_default_datacenter` (populated via live RunPod datacenters combo), `runpod_default_model_profiles`, `runpod_default_sv_workers_max`, `runpod_default_sv_idle_timeout`, `runpod_default_sv_exec_timeout`, `runpod_default_sv_flashboot`, and `runpod_low_balance_warn_days`, and relocate Download Acceleration (`HF_TOKEN`, `GITHUB_TOKEN`, `hf_fast_transfer`) and Docker Registry Auth (`runpod_registry_id`) into it.
  2. Auto-adjust ephemeral `Pod Volume (/workspace, GB)` and new `Network Volume` sizes to `recommendedVolumeGb(estGb)` whenever `MODEL_PROFILES` chips are toggled, while preserving free manual editing afterward.
  3. Enforce pre-populated volumes on Serverless creation, guide ephemeral Pods (`Pod Volume` + `VOLUME_READ_ONLY=false` + `VOLUME_AUTOPOPULATE=true` + dynamic `COMFY_PREP_TIMEOUT_S` + automatic non-terminating progress monitor + concurrent-download `409` lock), clear `runpod_endpoint_id` when the active Pod/Serverless is terminated/deleted, and display distinct Workflows submission banners for `no endpoint configured`, `Pod offline/terminated`, `ComfyUI failed`, and `Pod preparing` with 4s forced readiness polling on tab switch.
- **Consequences:** Cleaner Settings separation, zero stale dead-Pod URLs after deletion, accurate Pod readiness UX, and configurable Control Center defaults propagated immediately on save.

---

## ADR-048: IVIai Studio Wordmark Standardization, Asset Consolidation & Version Reset to 0.1.0

- **Date:** 2026-12-25
- **Status:** Accepted
- **Context:** The updated brand assets (`IVIai-studio-{dark,light}.{svg,png}`) introduced the mixed-case `IVIai` wordmark (uppercase `IVI`, lowercase `ai`), while the application UI, metadata, derived images, and generated executables still used `IVIAI Studio` / `iviai STUDIO` and carried over the upstream `0.2.11` / `0.1.13` version numbers.
- **Decision:**
  1. Standardize all user-visible brand text, logos, derived images (`img/logo-text.png`, `img/banner.png`, `forgehub-app/src/assets/background.jpg`, `img/background.jpg`), system tray labels, console scripts, and generated executables/artifacts to **`IVIai Studio`** / **`IVIai-Studio-*`**, while keeping internal code identifiers, environment variables (`IVIAI_*`), `.iviaiproj.json` sidecar extensions, and repository/Docker slugs unchanged for backward compatibility.
  2. Consolidate the four master `IVIai-studio-{dark,light}.{svg,png}` assets into `img/` and remove the obsolete `img/banner.jpeg` draft.
  3. Reset the IVIai Studio application and backend package version to **`0.1.0`** across `forgehub-app/package.json`, `forgehub-app/package-lock.json`, `pyproject.toml`, `forgehub_backend/desktop_native.py`, `iviai-studio-build.ps1`, and `CHANGELOG.md`.
- **Consequences:** Consistent `IVIai Studio` visual identity across all user-facing surfaces and installers, self-contained master assets in git, and a clean `0.1.0` baseline release version without breaking existing configs or backward compatibility.

---

## ADR-049: PyInstaller Bootloader Splash Screen, Split Lifespan Startup & Runtime `app_version`

- **Date:** 2026-12-25
- **Status:** Accepted
- **Context:** Standalone `--onefile` executables (`IVIai-Studio.exe`) extract Python and native dependencies to `%TEMP%\_MEI*` before any Python code runs, causing a silent startup delay (amplified by Windows Defender scanning and blocking `lifespan` tasks). Separately, `App.tsx` and `SettingsDialog.tsx` read `package.json` at Vite build time, which showed stale versions when `forgehub-app/dist/` was built before `version_sync.py --set` or packaged with `--skip-frontend`.
- **Decision:**
  1. **Bootloader Splash (`--splash`):** Use PyInstaller's C-level `Splash` (`render_splash_image()` + `patch_spec_splash()` in `packaging/build_standalone.py`) on Windows and Linux (skipped on macOS) so the splash appears in `<100 ms` during `--onefile` extraction, updated via `pyi_splash` in `launcher.py` and closed on `/health` readiness, single-instance exit, or error.
  2. **Split `lifespan` Startup:** Keep `migrate_legacy_outputs` and `sync_media_index` awaited before `yield` (preserving Media Library startup consistency) while moving `resume_active_jobs()`, `resume_active_batches()`, and `cleanup_expired_renders` to a background `asyncio.Task`.
  3. **Runtime `app_version` & Release Build Order:** Expose `app_version: APP_VERSION` from `GET /config` and `GET /settings` as the UI's live source of truth, run `npm run build` *after* `version_sync.py --set` in `release-publish`, and guard `--skip-frontend` in `build_standalone.py` when `package.json` is newer than `dist/index.html`.
- **Consequences:** Immediate visual feedback from double-click to browser launch (~3 MB binary size increase on Windows/Linux), faster `/health` readiness, and guaranteed version consistency across the executable, tray, splash, and web UI.

---

## ADR-050: End-to-End Live Preview Toggle & Comfy Cloud API v2 SSE/Polling Resilience

- **Date:** 2026-12-25
- **Status:** Accepted
- **Context:** The sticky-header `Live Preview` toggle (`App.tsx`) had no effect on RunPod or Comfy Cloud jobs: `_submit_single_job` (`main.py`) skipped workflows without an explicit `meta.live_preview` block and omitted disabled state instead of signaling `enabled: False`, while batch submissions dropped `live_preview` altogether. Separately, Comfy Cloud API v2 jobs (`provider: "comfy_cloud"`) failed to surface previews or sampler telemetry reliably because (1) `cloud.comfy.org` ignores `extra_data.preview_method` for API-key callers and lacks `ModelPreviewOverrideKJ`/`taeh3` for 5D MiniMax H3 latents, (2) `stream_job_events` died permanently after `sock_read=60`s or >512 KB base64 lines, (3) `_listen_comfy_cloud_sse` did not terminate on `"succeeded"`/`"canceled"`/`"expired"`, and (4) `event: output`, `current_node_class`, and HTTP polling `raw["progress"]` were ignored.
- **Decision:**
  1. **True End-to-End Toggle (`main.py`, `executor.py`, `iviai-server/handler.py`):** Propagate `request.live_preview` for all workflows (single and batch), send `{"enabled": False}` when off (omitted on `public_endpoint`), suppress local preview ingestion (persisted via `_live_preview_disabled`), and pass `extra_data.preview_method = "none"` to Comfy Cloud / ComfyUI `v0.49.3` so GPU/CPU preview decoding is skipped completely on RunPod (saving ~5–25s and ~0.5–1.5 GB VRAM on multi-frame video workflows).
  2. **Comfy Cloud SSE & Polling Hardening (`comfy_cloud_client.py`, `executor.py`):** Reconnect `_listen_comfy_cloud_sse` with backoff until terminal v2 states, raise `read_bufsize` to `4 MB`, follow `urls.events`, map `event: output` intermediate media with `base_url`-scoped auth headers, map `current_node_class` to `node_type`, and extract `raw["progress"]` in `_normalize_comfy_cloud_status`.
  3. **Contextual UI Hint (`App.tsx`, `i18n.ts`):** Keep the toggle active on `comfy_cloud` workflows with a 4-locale tooltip explaining that Comfy.org previews depend on remote API frames or intermediate outputs (no step-by-step video preview).
- **Consequences:** Disabling Live Preview delivers real speed/VRAM savings on RunPod video jobs, and Comfy Cloud jobs reliably receive progress, sampler ETA, and supported static/intermediate previews without SSE zombie connections or 60s dropouts.

---

## ADR-051: Race-Free Single-Owner SSE Wakeup, Bounded `/status` Timeout (`?lite=1`) & Live Parameter Timer

- **Date:** 2026-12-25 (updated 2026-12-26)
- **Status:** Accepted
- **Context:** On RunPod Pods with Live Preview enabled, `GET /status/{job_id}` previously inherited `RunPodClient`'s 120s session timeout while re-sending up to ~680 KB inline `progress.preview.b64` payloads over `*.proxy.runpod.net`, stalling `_poll_once` for 120s while `_listen_pod_sse` discarded `event: done`. An initial fix spawned `_handle_sse_done` via an unreferenced `asyncio.create_task` and called `mon.cancel()`, which introduced a race condition on ~7.9–8.3 MB inline base64 videos (< 8.39 MB `aiohttp` `2 * 4 MiB` line threshold): when `event: done` arrived just as `_monitor_job` entered `_ensure_finalize`, `mon.cancel()` propagated `CancelledError` into the shared `_finalize_job` task (and the unreferenced task risked Python 3.14 GC reaping), stranding jobs indefinitely on `"Uploading outputs"`, while a `15s` total `/status` timeout risked cutting off active multi-MB inline status downloads.
- **Decision:**
  1. **Bounded `/status` Timeout & Lite Polling (`runpod_client.py`, `executor.py`, `iviai-server/pod_server.py`):** Set `RunPodClient.status()` to `ClientTimeout(total=45, sock_connect=10, sock_read=15)` so dead sockets fail fast in 15s without aborting active multi-MB inline downloads, pass `?lite=1` on Pod URLs when SSE is active so `pod_server.py` omits `progress.preview.b64`, and keep polling at `5s` while Pod SSE is connected.
  2. **Single-Owner `asyncio.Event` Wakeup (`executor.py`):** Remove `_handle_sse_done` and cross-task `mon.cancel()`. Raise `_listen_pod_sse` `read_bufsize` to `32 MB`, store any received terminal `done` payload in `_sse_terminal_payloads`, and call `_wake_monitor(job_id)` (setting `_poll_wake_events[job_id]`, also wired for Comfy Cloud terminal SSE `status` events). `_monitor_job` awaits `wake_ev.wait()` instead of blind `asyncio.sleep()`, consumes `_sse_terminal_payloads` to skip redundant `/status` round-trips when `output` is present, and remains the sole owner of `_ensure_finalize` / `_finalize_job`.
  3. **Synchronized Active Timer (`JobTimingMetrics.tsx`):** Run a 1s interval tick for active jobs (`queued`, `in_progress`, `downloading`) aligned to `started_at`, snapping to exact server-reported timings on completion.
- **Consequences:** Eliminates 120s post-completion stalls and cross-task cancellation races during finalization, prevents multi-MB `/status` cutoffs, and keeps the Parameters timer synchronized with `ActiveJobsBar`.

---

## ADR-052: Zero-Trust Per-Pod `POD_API_KEY` Isolation, Strict RunPod Host Boundary & Guided Onboarding (Rejecting `rp login`)

- **Date:** 2026-12-26
- **Status:** Accepted
- **Context:**
  1. `_inject_pod_runtime_env()` in `forgehub_backend/runpod_client.py` previously copied the account-wide `RUNPOD_API_KEY` (`rpa_*`) into GPU Pods as `POD_API_KEY`, while ~25 backend call sites read `SETTINGS.runpod_api_key` directly and `chat_proxy.py` / `main.py` used substring checks (`"api.runpod.ai" in url`). Meanwhile, inside GPU Pods, RunPod can inject its own Pod-scoped `RUNPOD_API_KEY`, `pod_server.py` previously fell back to `RUNPOD_API_KEY` when `POD_API_KEY` was unset, and ComfyUI's child process inherited Pod/RunPod/S3 environment variables — exposing secrets to third-party custom nodes.
  2. Evaluated RunPod CLI's `rp login` against official `docs.runpod.io` for lay-user onboarding: `rp login` still requires copying an API key from the browser and pasting it into a masked terminal prompt while persisting a broad-scoped, non-expiring plaintext key in `~/.runpod/config.toml`, and bundling/invoking an external CLI conflicts with the 28.6 MB standalone `--noconsole` executable (`ADR-040`).
- **Decision:**
  1. **Per-Pod `POD_API_KEY` Isolation & Strict Host Boundary (`runpod_auth.py`, `runpod_client.py`, `executor.py`, `main.py`, `chat_proxy.py`):** Centralize all `RUNPOD_API_KEY` reads through `get_runpod_api_key()`, restrict account key transmission strictly to `is_runpod_platform_url()` (`api.runpod.io` and `api.runpod.ai`), generate random 256-bit `iviai_pod_<secrets.token_urlsafe(32)>` tokens per Pod in `_inject_pod_runtime_env()`, persist them atomically in `SETTINGS.default_data_dir / "pod_tokens.json"` (`0600` on Unix, machine-local outside shared `storage_dir`), auto-discover tokens across machines via `GET /v2/pods` / `GET /v2/pods/{id}` (`ingest_pods_env`, `resolve_pod_token` with 60s negative-lookup cache and 1-time HTTP 401 refresh retry), and enforce zero fallback to `RUNPOD_API_KEY`. Omit a legacy `rpa_*`-in-Pod compatibility layer since the project is pre-release with no active Pods.
  2. **Worker Container Hardening (`iviai-server/pod_server.py`, `handler.py`):** Read `POD_API_KEY` strictly without `RUNPOD_API_KEY` fallback (logging a startup warning if `POD_API_KEY` starts with `rpa_`), strip `POD_API_KEY`, `RUNPOD_API_KEY`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`, `S3_ACCESS_ID`, and `S3_ACCESS_SECRET` from ComfyUI's subprocess environment via `_comfy_subprocess_env()` (preserving `HF_TOKEN`), and redact `iviai_pod_*` tokens and `S3_ACCESS_SECRET` in `redact_secrets()`.
  3. **Reject `rp login`; Adopt Guided In-App Onboarding + Local DPAPI (Deferred to Phase 3):** Do not bundle or require `rp login`. Instead, defer Phase 3 to implement guided visual RunPod API key onboarding (live `/v2/billing/balance` check + `$0` credit prompt), Windows DPAPI (`CryptProtectData`) encryption for `runpod_api_key` and `pod_tokens.json`, and optional passive detection of existing `~/.runpod/config.toml` via stdlib `tomllib`.
- **Consequences:** Compromising ComfyUI or third-party custom nodes inside a Pod cannot expose account-wide `RUNPOD_API_KEY` or S3 credentials; multi-PC Pod auth remains transparent; and lay-user onboarding stays purely visual inside IVIai Studio without external CLI dependencies.
