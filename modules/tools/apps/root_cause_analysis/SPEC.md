# Root Cause Analysis — Specification

**App version:** 0.1.0 (`app.json` `versionTag`)
**Last reviewed against code:** December 2026
**Platform:** Cognite Flows (embedded in Cognite Fusion), `infra: appsApi`

This is the behavioral and technical specification of the app as built. It is the single source of truth for what the app does, which CDF resources it touches, and the contracts it keeps with the Toolkit module. Product goals, personas, and success metrics are in [PRD.md](PRD.md). Setup, deployment, and troubleshooting are in [README.md](README.md). Coding conventions are in [AGENTS.md](AGENTS.md).

Update this file in the same change whenever user-visible behavior, a CDF read/write, or a config/agent contract changes.

Requirement keywords: **MUST** = enforced by code or tests; **SHOULD** = intended, not enforced.

---

## 1. System overview

A single-page React app (Vite) hosted in Fusion via `@cognite/app-sdk`. It has no backend. All data comes from CDF through the signed-in `CogniteClient`, from two CDF AI agents, and from one config node.

```text
Fusion host ── CogniteSdkProvider ── AppConfigGate ── ErrorBoundary
   ── NavigationProvider ── HostAppProvider ── Navigation (header)
        └─ AgentAvailabilityGate ── AgentWorkflowBar + page (lazy)
```

| Concern | Mechanism |
|---|---|
| Auth, project, base URL | `CogniteSdkProvider` / `HostAppAPI` (never hardcoded) |
| Runtime configuration | One DMS node `inst_rca_app_config` / `rca_config`, loaded and Zod-validated at startup |
| Evidence gathering | CDF agent `config.agents.dataRetrievalExternalId` (query tool only) |
| RCA drafting | CDF agent `config.agents.rcaAnalysisExternalId`, multi-turn chat with a `navigate_cause_map` client tool |
| Follow-up chat | Fusion Ask Atlas (PAIA) sidebar via host API, seeded with the draft |
| Persistence | `sessionStorage` (navigation shell) + IndexedDB (evidence and RCA layers) |
| Export | Browser print (PDF) and Industrial Canvas written to DMS |
| Concurrency | All CDF calls go through `cdfTaskRunner` (`src/shared/utils/semaphore.ts`) |

Non-goals are listed in [PRD §5](PRD.md#5-non-goals).

---

## 2. Startup and gating

Startup is a chain of gates. Each blocks the workflow until it passes.

### 2.1 Host connection (`CogniteSdkProvider`)

- **SR-1** While connecting, the app MUST show "Connecting to CDF…" (`role=status`).
- **SR-2** If the host connection fails, the app MUST show "Failed to connect to CDF" (`role=alert`). Opening the app outside Fusion ends here.

### 2.2 Config gate (`AppConfigGate`)

- **SR-3** The app MUST list data models in `dm_sol_rca_app` (`allVersions=false`), take the latest `RCAConfig_SOL`, read the `RCAConfig` view version from it, then retrieve node `inst_rca_app_config` / `rca_config`.
- **SR-4** The node MUST be validated by `parseConfigNode` (`src/app-config/schema.ts`, `z.strictObject`). All issues are reported together as `RCAConfig.<path>: <message>`.
- **SR-5** Failures MUST map to one of these setup screens (`AppConfigLoadError.kind`), each with a fix hint and **Retry**:

| `kind` | Screen title | Trigger |
|---|---|---|
| `schemaMissing` | Root Cause Analysis is not set up | Data model or view missing in `dm_sol_rca_app` |
| `notFound` | Root Cause Analysis config was not found | Node missing |
| `forbidden` | You can't read the Root Cause Analysis config | HTTP 403 |
| `unsupportedVersion` | This config version is not supported | `schemaVersion` ≠ `1` |
| `invalid` | The Root Cause Analysis config is invalid | Zod validation failed |
| `network` | The config could not be loaded | Transient API/network error |

- **SR-6** Config MUST NOT be read at module import time. Hooks/components use `useAppConfig()`; plain services use `resolveAppConfig(override?)`.
- **SR-7** The app has no in-code defaults for config values. Missing config is an error, not a fallback.

### 2.3 Agent gate (`AgentAvailabilityGate`)

- **SR-8** After config loads, the app MUST call `/ai/agents/byids` for `agents.dataRetrievalExternalId` and `agents.rcaAnalysisExternalId` (React Query, `staleTime` 5 min, no retry).
- **SR-9** While checking: "Checking CDF agents…". If either agent is missing or inaccessible, the workflow MUST be replaced by `AgentAvailabilityAlert` listing the issues, with **Retry**. The header stays visible.

---

## 3. Navigation and state

### 3.1 Pages

`Page` = `landing` | `incident` | `equipment-overview` | `data-retrieval` | `analysis-rca` | `report-generation`. `WorkflowType` = `investigation` | `null`. Pages are lazy-loaded behind a "Loading page" fallback. State is a reducer (`navigationReducer`) in `NavigationProvider`.

### 3.2 Workflow bar (`AgentWorkflowBar`)

- **NAV-1** The bar is hidden on landing and shown otherwise, with four chevron steps: Equipment Overview → Data Retrieval → RCA Analysis → Report Export, plus a progress bar and `Step N of 4` for assistive tech (where `N` is the current step, 1–4).
- **NAV-2** A step is navigable only if its index ≤ the max reachable index: step 1 once a flow is active (starting point selected), step 2 once evidence exists (in memory or stored) or step 2 is visited, steps 3 and 4 once an RCA exists (in memory or stored) or visited. Unreachable steps are disabled.
- **NAV-3** Jumping forward MUST first load stored evidence/RCA layers from IndexedDB when memory is empty.
- **NAV-4** The refresh icon (**New RCA**) MUST open a confirmation ("Start a new RCA?", confirm label "Start New RCA") before discarding the investigation and returning to landing.

### 3.3 Header (`Navigation`)

- **NAV-5** Clicking the app title returns to landing and resets the flow. If the investigation has evidence or an RCA, a confirmation dialog MUST be shown first.
- **NAV-6** The header shows the logo and `branding.appName`, on a fixed Fjord (blue) accent theme.

### 3.4 Investigation identity and persistence

- **NAV-7** `StartingPointData` = `{ asset: AssetSummary, problemDescription: string, notification?: StartingPointNotification }`. It is the only starting-point carrier through navigation, persistence, and prompts.
- **NAV-8** The **investigation session key** is derived from `STARTING_POINT_IDENTITY_DEFS`: sorted `segment:space:externalId` pairs for `asset` (required) and `notification` (optional), joined with `|`, then `|id:<hash>` covering the problem description. Changing the problem description therefore creates a new session.
- **NAV-9** Two persistence layers:

| Layer | Store | Contents | Notes |
|---|---|---|---|
| Navigation shell | `sessionStorage`, key `rca-template-nav-session-<project>[-<appExternalId>][-<userIdentifier>]` | `currentPage`, `activeFlow`, `startingPoint`, `savedAt` (schema v2) | Debounced 300 ms; invalid or wrong-version snapshots are discarded |
| Investigation session | IndexedDB `rca-template-investigations`, store `sessions` | Meta, evidence layer (`ParsedEvidence` + removed items), RCA layer (markdown text + committed cause-map levels) (schema v2) | LRU: at most **10** sessions; oldest evicted, also on quota errors |

- **NAV-10** On reload with a saved shell snapshot, the app MUST restore the page and starting point. If the restored page is `data-retrieval`, `analysis-rca`, or `report-generation`, evidence (and for the last two, RCA) MUST be auto-hydrated from IndexedDB.
- **NAV-11** Storage failures (unavailable, full) MUST NOT break navigation; state continues in memory.
- **NAV-12** Changing the starting point to a different session key MUST clear the old session's evidence and RCA layers.
- **NAV-13** Resetting the flow ("New RCA") clears the `sessionStorage` snapshot, the active IndexedDB session layers, and in-memory state.

### 3.5 Entry modes

When a cached layer exists for the current session, the primary buttons **resume** and the dropdown offers a fresh run:

| Control | Page | No cache | Cache exists |
|---|---|---|---|
| Start data retrieval | Equipment Overview | Primary runs fresh | Primary = **Continue to data retrieval** (use cached); menu item **Run fresh data retrieval** (shows cache age) |
| Continue to RCA analysis → | Data Retrieval | Primary runs fresh | Primary uses cached RCA; menu item **Re-run RCA analysis** (shows cache age) |

While the store is checked the button reads "Checking for saved data…" and is disabled. Entry mode (`use-cached` | `run-fresh`) is set in navigation state and consumed once by the destination page.

---

## 4. Workflow steps

### 4.1 Landing

- Shows `branding.landing` headline, subheadline, and one card with a **New Investigation** button → `incident`. There is no other entry path.

### 4.2 Intake (`incident`)

**Purpose:** choose a starting point and describe the problem.

- **INT-1** One unified search input queries assets and notifications. No search runs for fewer than **2** characters; input is debounced **300 ms**.
- **INT-2** Asset search uses `instances.search` (full text; AND first, then OR fallback) over the configured intake views. Notification search uses prefix match on `externalId` and `name`. Result caps come from `limits.intakeAssetResultLimit` and `limits.notificationSearchLimit`.
- **INT-3** Results MUST visibly distinguish assets from notifications. Exactly one result auto-selects.
- **INT-4** Selecting an asset shows an asset chip. Selecting a notification shows a notification chip plus a resolved asset chip when the notification links one, and prefills the problem description from title, description, and Start time (status excluded; editable).
- **INT-5** A notification with no linked asset leaves the asset unresolved and shows a manual asset search.
- **INT-6** **Start investigation** is disabled until an asset is resolved and the problem description is non-empty. On start, the flow becomes `investigation` and the app opens Equipment Overview.
- **INT-7** Chips are config-driven (`viewMappings.<view>.intakeSelection` + `VIEW_UI` + `buildIntakeSelectionDisplay`), not per-type components.

### 4.3 Step 1 — Equipment Overview

- **EQ-1** MUST fetch the full primary asset by `space` + `externalId` (no re-selection). Loading and error states are shown; error offers **Retry** and hides **Start data retrieval**.
- **EQ-2** MUST show asset name, external ID, problem description, and the intake notification (title + external ID) when present.
- **EQ-3** Scalar properties render as label/value rows; hierarchy fields (`root`, `path`, `parent`) and complex values (relations, nested objects) are omitted. Empty state when none. Long values are truncated with the full value in `title`.
- **EQ-4** ISO 14224 panels (equipment class, failure modes, mode–mechanism matrix, severity and detection annex tables) render from **bundled** data (`src/data/iso14224Reference.ts`), never from CDF.
- **EQ-5** The profile is resolved by keyword match on asset `classDescription`/`equipClass`, then description/name. Bundled profiles: pump, compressor, turbine, heat exchanger, vessel/separator. Unknown class → fallback copy plus shared annex tables.
- **EQ-6** **Change equipment or problem** opens a modal with current values pre-filled. If evidence or RCA exists for the session, a confirmation about discarded progress MUST come first.
- **EQ-7** Opening the page with no active flow prompts a return to home.

### 4.4 Step 2 — Data Retrieval

- **DR-1** On entry (fresh mode), the app MUST run the data retrieval agent with a prompt built from `prompts.evidenceRetrieval` (asset ref, bucket list from the registry, JSON keys, optional fenced problem line). Progress feedback is shown. An agent error reply (no recognised evidence keys), SSE `error` event, or empty reply MUST fail with an error and **Retry** (never silently becoming "no files found") while keeping session context.
- **DR-2** The agent response is parsed (JSON may be wrapped in markdown) into `ParsedEvidence` via `parseEvidenceAgentPayload`, then **enriched** by DMS retrieval (`enrichEvidence`, batched by `limits.instanceRetrieveBatchSize`).
- **DR-3** Tabs are registry-driven (`DATA_RETRIEVAL_TAB_KINDS`): Files, Time Series, Notifications, Work Orders, plus related Assets. Each tab shows a count or explicit empty state. Zero results is valid and does not block continuing.
- **DR-4** Files are grouped by category in accordions that start open and stay open when files are removed. A category toggle includes/excludes all its files at once; partially curated categories show `selected/total`.
- **DR-5** Flat evidence tabs have a select-all checkbox with indeterminate state and `selected/total` count; the Files tab provides per-category select-all checkboxes. The count tooltip states how many items feed the RCA.
- **DR-6** Removing an item hides it by default. A **Show all evidence** / **Show only included evidence** control appears only in tabs that have removed items.
- **DR-7** Items open an in-page preview panel: files (PDF, image, TIFF, Outlook `.msg`, text, with diagram annotation overlays), time series (chart from datapoints), notifications, work orders, and related assets (instance property preview). Previews offer an **Open in Fusion** link.
- **DR-8** The header shows the starting point (asset name + ID, notification title + ID, problem description). **Continue to RCA analysis →** sits right-aligned in the same header box, separate from the tab bar (see §3.5 for cached behavior).
- **DR-9** Evidence and curation state are cached per session key in memory and IndexedDB. Cached-vs-fresh is chosen at the entry buttons (§3.5), not on the page.

### 4.5 Step 3 — RCA Analysis

- **RCA-1** Guards: no active investigation → "Back to intake"; evidence hydrating → "Loading saved evidence…"; no evidence cached → "Go to data retrieval".
- **RCA-2** Fresh entry MUST call the analysis agent programmatically (not via the PAIA panel) with the prompt from `prompts.rcaAnalysis`, built from the **included** (non-removed) evidence via `RCA_REF_RESOURCE_DEFS`, a related-assets section when `evidence.assets` is non-empty, and the equipment-class instruction.
- **RCA-3** The chat loop is multi-turn and bounded (`MAX_MESSAGES_PER_TURN`); exceeding it is an error. Streaming progress and status messages are shown while generating.
- **RCA-4** The agent request registers the `navigate_cause_map` client tool. Each valid call pushes a level to `causeMapStore` and the **Cause map** sidebar animates levels live; unknown `parent_path` or `selected_key` values are rejected with `ok: false` without pushing to the store. The sidebar is resizable (260–520 px, persisted) and collapsible; the evidence sidebar is resizable (280–560 px, persisted).
- **RCA-5** The draft is markdown with: executive summary, failure mode hypothesis, evidence review, root cause analyses with a **5-whys table per hypothesis** (columns Why / Response / Data / Missing Data), and recommendations.
- **RCA-6** `cdf-source-ref` links render as typed badges that open the matching evidence preview. Valid URL forms: `https://cdf-source-ref/<type>/<space>/<externalId>` where `<type>` is a registry `cdfSourceRefType` (file, timeseries, notification, work order) or `asset` / `equipment`. Refs not in the cache are resolved lazily from CDF (`useSourceRefResolver`) and merged into the session evidence.
- **RCA-7** On success the draft text and committed cause-map levels are saved to the session's RCA layer. Revisiting (workflow bar, reload, or cached entry) MUST show the committed hierarchy and draft **without re-running the agent**. No cause-map data → explicit empty state.
- **RCA-8** Failure shows the error with **Retry** and no export action.
- **RCA-9** When a draft exists, **Export & share RCA** → Report Export.
- **RCA-10** **Ask Atlas** is shown only when a draft exists and the host API is connected (running in Fusion). Behavior:
  1. First open per session key: register the agent server on demand, open PAIA in sidebar mode with `agents.rcaAnalysisExternalId`, send the short visible seed (`prompts.askAtlasSeedMessage`, `newSession: true`), and expose the full draft off-screen at `<agents.resourceServerUri>://rca-draft` (context wrapped by `askAtlasContextPrefix` / `askAtlasContextSuffix`).
  2. Later opens for the same session key only reopen the sidebar (no re-seed); the resource always reflects the latest draft.
  3. Re-running the analysis updates the resource without re-seeding.
  4. Open failures show an inline error.
- **RCA-11** In dev mode (`import.meta.env.DEV`) a developer-only button shows the raw agent conversation as collapsible JSON. It MUST NOT render in production builds.

### 4.6 Step 4 — Report Export

- **REP-1** The page reads the starting point and cached RCA text. If none: an explicit empty state with a link back to RCA Analysis. If no starting point: link to landing.
- **REP-2** The report header shows asset name, source ID (when present), CDF external ID, problem description, and the intake notification when present. The body renders the RCA markdown (Streamdown `MessageResponse`).
- **REP-3** **Download PDF** MUST call `window.print()`. Print CSS (`src/styles.css` `@media print`) hides the header, workflow bar, and action bar; resets shell wrappers so multi-page output is not clipped (`print:h-auto print:overflow-visible`); renders white background with dark text.
- **REP-4** **Open in Industrial Canvas** (§6) is disabled while exporting, with no primary asset, or when the session has no evidence (a hint explains why).
- **REP-5** Canvas errors render inline and, when a canvas was already created, include an **Open canvas in Fusion** link. Non-fatal populate warnings are listed.

---

## 5. AI agents

Both agents are Toolkit resources deployed by this module. External IDs, view refs, and data-model refs are shared between `default.config.yaml`, `data_modeling/rca_config.Node.yaml`, and `agents/*.Agent.yaml`; `src/app-config/toolkit-drift.test.ts` enforces alignment.

### 5.1 Data retrieval agent (`agent_rca_data_retrieval`)

- Tools: one **query** tool scoped to the Core (`cdf_cdm` / `CogniteCore` / `v1`) and Process Industries (`cdf_idm` / `CogniteProcessIndustries` / `v1`) data models. No Python tools.
- Behavior: a deterministic one-hop crawl. `list_instances` / `retrieve_instances` only, never `search_instances`.
- Relation filters: list relations (`CogniteFile.assets`, `CogniteTimeSeries.assets`, `CogniteMaintenanceOrder.assets`) use `containsAny`; single relations (`CogniteNotification.asset`, `CogniteAsset.parent`) use `equals`.
- Output: JSON only, with keys `files`, `time_series`, `notifications`, `work_orders`, and `related_entities` or `related_assets` (the shipped agent YAML emits `related_assets`; the prompt requests `related_entities` and the parser accepts both).
- Caps and ordering: files `limits.evidenceMaxFiles` (default 50, `externalId` asc); time series `limits.evidenceMaxTimeSeries` (default 50, `name` asc, then `externalId`); notifications and work orders 50 (`sourceCreatedTime` desc, nulls last, then `externalId`); related entities `limits.evidenceMaxRelated` (default 15) after merge. Under the cap return everything. Never rank or filter by problem text. Caps are also enforced in the app when parsing the agent payload.
- Related entities (always attempted): the primary's **parent** (type `asset`) and the **children** whose `parent` equals the primary (type `equipment`, sorted by `name`). Never the primary itself, siblings, or further hops. Merge order: parent, then children.

### 5.2 RCA analysis agent (`agent_rca_analysis`)

- Tools: the same query tool, `queryTimeSeriesDatapoints`, `askDocument`.
- Client tool supplied by the app per request: `navigate_cause_map` (walks `src/assets/merged_cause_maps.json`, which is stored in a normalized `{ causeBlocks, maps }` format and expanded once at module load by `expandCauseMaps()` in `navigateCauseMap.ts`; failure-mode codes are labeled there as well).
- Also used as the Ask Atlas agent, reading `<resourceServerUri>://rca-draft`.
- Model default for both agents: `cognite/balanced` (`rca_*_agent_model`).

### 5.3 Other LLM calls

The app makes direct chat-completion calls for Industrial Canvas export only: layout extraction (`prompts.canvasLayout`) and supplementary time-series selection (`prompts.timeSeriesSelection`). The RCA text sent to each is truncated to `limits.maxPromptReportChars`. Both validate their output against typed schemas before use.

### 5.4 Prompt templates

Ten templates live on `config.prompts`: `rcaAnalysis`, `rcaAnalysisEquipmentClassSuggested`, `rcaAnalysisEquipmentClassUnknown`, `rcaAnalysisSourceReferencing`, `evidenceRetrieval`, `canvasLayout`, `timeSeriesSelection`, `askAtlasContextPrefix`, `askAtlasContextSuffix`, `askAtlasSeedMessage`. Placeholders use `<<token>>`.

- **PR-1** Each template MUST contain all of its required placeholders and MUST NOT contain any unknown placeholder. This is enforced at config load (`PROMPT_PLACEHOLDERS` in `schema.ts`); a violation fails the `invalid` setup screen.

---

## 6. Industrial Canvas export

Triggered from Report Export. Orchestrated by `useRcaCanvasExportViewModel` → `populateRcaCanvasFromReport`; DMS writes via the vendored `src/canvas-builder/`.

**Prerequisites:** the Industrial Canvas data model (`canvas.schemaSpace`) exists; the user can read/write `canvas.instanceSpace` and `solutionTag.instanceSpace`; evidence is in the session cache. There is no pre-flight ACL check; permission errors surface at export time.

**Flow and progress steps:** preparing evidence catalog (8%) → checking for existing canvases (18%) → creating (28%) or resetting an existing canvas (28%) → resolving Fusion link (35%) → populating (40–95%) → "Canvas ready" (100%). A progress dialog shows the steps.

- **CAN-1** The canvas name is `RCA - <asset name>`. If canvases with that name prefix exist, `CanvasNameConflictDialog` ("Canvas already exists") MUST offer **Cancel**, **Create new** (unique name), and, when exactly one match exists, **Overwrite existing** (resets the canvas shell). With several matches only **Create new** is offered besides Cancel.
- **CAN-2** Content, top to bottom:
  1. **Incident summary:** problem-description sticky, intake notification card (if any), primary asset card.
  2. **5-whys pathways:** an LLM extracts rows from the RCA markdown; the resolver places evidence cards and stickies for present vs missing data, one rectangle per hypothesis row.
  3. **Notification timeline:** horizontal cards, oldest → newest.
  4. **Primary asset section:** asset/equipment boxes with linked files and time series.
- **CAN-3** The catalog is built from the session evidence cache (`buildInvestigationRcaCatalog`); there is no separate fetch for notifications or work orders. Supplementary time series are capped by `limits.canvasMaxSupplementaryTimeSeries`.
- **CAN-4** Created canvases are tagged with the solution tag `rca-troubleshooting-rca` in `solutionTag.instanceSpace`. This id MUST NOT change on existing projects (it is how exported canvases are found).
- **CAN-5** Author attribution uses `profiles.me()` and falls back to `root-cause-analysis`.
- **CAN-6** Overwrite generates new canvas content before modifying the existing canvas and preserves existing `visibility`, `createdBy`, and non-RCA `solutionTags` (adding the RCA tag if missing). On success the app opens the canvas in a new tab (`rel=noopener`) using a Fusion link built from `fusion.*` and the hostname; if no organization can be resolved and `fusion.fallbackOrganization` is absent, the Fusion link is omitted.
- **CAN-7** Writes are batched by `limits.upsertBatchSize` / `deleteBatchSize`, and list/pagination loops are bounded.

---

## 7. Configuration contract

### 7.1 Config node

| Item | Value |
|---|---|
| Schema space | `dm_sol_rca_app` |
| Instance space | `inst_rca_app_config` |
| Data model | `RCAConfig_SOL` (version from `rca_config_version`, default `v1`) |
| Container / view | `RCAConfig` |
| Node external id | `rca_config` |
| `schemaVersion` | `1` |

These identifiers are literals in `src/app-config/config-location.ts` and in `data_modeling/`. The view version is discovered at startup from the latest data model, so a version bump needs no app rebuild.

### 7.2 Sections

| Section | Holds |
|---|---|
| `dataModel.views` | View coordinates: `asset`, `equipment`, `file`, `fileCategory`, `timeSeries`, `notification`, `workOrder`, `diagramAnnotation` |
| `viewMappings` | Per-view `nameProperties`, `descriptionProperty`, `sourceIdProperty`, `isoClassProperties`, `timelineDateProperties`, `categoryProperty`, `categoryCodeProperty`, `categoryNameProperties`, `canvasDisplayProperties`, `previewDisplayProperties` (`null` = all scalars), `instancePreview`, `assetRelations` (`{ property, cardinality, refSource }`), `search`, `intake`, `intakeSelection` |
| `agents` | `dataRetrievalExternalId`, `rcaAnalysisExternalId`, `resourceServerUri`, `agentsApiVersion`, `chatApiVersion`, `maxMessagesPerTurn` |
| `canvas` | `schemaSpace`, `instanceSpace`, view versions |
| `solutionTag` | View, `instanceSpace`, `externalId` |
| `fusion` | `hostSuffix`, workspace slugs, `fallbackOrganization` |
| `cluster` | `apiHostSuffix` (non-nullable in `RCAConfig.Container.yaml`) |
| `llm` | Optional `model`, plus `{ maxCompletionTokens, temperature }` for `canvasLayout`, `timeSeriesSelection`, and `defaults` |
| `conventions` | `relatedEntityIdPrefixes`, `incidentFileCategoryCodes`, `incidentFileCategoryNamePattern` |
| `limits` | Evidence caps (`evidenceMaxFiles`, `evidenceMaxTimeSeries`, `evidenceMaxRelated`), search limits, DMS batch sizes (1–1000), `canvasListPageSize`/`canvasListMaxPages`, `annotationQueryLimit`/`annotationMaxRecords`, `datapointsLimit`, `maxPromptReportChars`, `timeSeriesPreviewDays`, search debounce/min-length/stale times, agent/details stale times |
| `prompts` | Fifteen templates/schemas/descriptions (`rcaAnalysis`, `rcaAnalysisEquipmentClassSuggested`, `rcaAnalysisEquipmentClassUnknown`, `rcaAnalysisSourceReferencing`, `evidenceRetrieval`, `canvasLayout`, `timeSeriesSelection`, `canvasLayoutJsonSchema`, `timeSeriesSelectionJsonSchema`, `jsonOnlySystem`, `jsonRetry`, `navigateCauseMapToolDescription`, `askAtlasContextPrefix`, `askAtlasContextSuffix`, `askAtlasSeedMessage`) |

- **CFG-1** Sections are `z.strictObject`: unknown keys inside a section fail validation. Unknown top-level view properties are ignored.
- **CFG-2** What needs a **rebuild** (code-owned, not config): branding and logos, UI labels/icons/chip formatters (`VIEW_UI` in `src/services/cdfViews.ts`), bundled ISO 14224 data, new evidence or intake types, and renaming/removing a key inside a config section (also bump `schemaVersion`).
- **CFG-3** `cdf deploy` overwrites the node. The module is the source of truth; edits in the Fusion UI are lost.

Agent chat calls the public `ai/agents/chat` endpoint (`agentExternalId`, `stream: true`) through the SDK (`authenticatedPost` / `client.post` with `responseType: "text"`), inside `cdfTaskRunner`. The API version is pinned by `agents.chatApiVersion` (`beta`). `@cognite/sdk` has no `agents` resource and its HTTP client buffers the whole response, so the SSE body is parsed after each turn completes: progress events are delivered per turn rather than live, and the `AbortSignal` is honoured between turns (it cannot cancel an in-flight request). SSE size/event caps still apply.

### 7.3 `app.json`

`name`, `description`, `externalId` (`root-cause-analysis`), `versionTag`, `infra: appsApi`, and `deployments[]` (CLI-only: `org`, `project`, `baseUrl`, `deployClientId`, `deploySecretName`). `deployments` is never read at runtime. `externalId` namespaces session storage. The committed file ships placeholder deployment values; do not commit real org/project values.

### 7.4 `manifest.json`

Network permissions for Google Fonts (`fonts.googleapis.com`, `fonts.gstatic.com`) so `@cognite/aura` fonts load under the host CSP.

---

## 8. CDF touchpoints

### 8.1 Reads (shipped defaults)

| Role | View | Used for |
|---|---|---|
| `asset` | `cdf_cdm.CogniteAsset` v1 | Intake search, primary asset, parent, related assets |
| `equipment` | `cdf_cdm.CogniteAsset` v1 | Equipment-like children (`parent` = primary) |
| `file` | `cdf_cdm.CogniteFile` v1 | Evidence files (`assets[]`, `containsAny`) |
| `fileCategory` | `cdf_cdm.CogniteFileCategory` v1 | File grouping |
| `timeSeries` | `cdf_cdm.CogniteTimeSeries` v1 | Evidence time series (`assets[]`, `containsAny`) |
| `diagramAnnotation` | `cdf_cdm.CogniteDiagramAnnotation` v1 | Annotation overlays in the file viewer |
| `notification` | `cdf_idm.CogniteNotification` v1 | Intake search; evidence (`asset`, `equals`) |
| `workOrder` | `cdf_idm.CogniteMaintenanceOrder` v1 | Evidence (`assets[]`, `containsAny`) |
| config | `dm_sol_rca_app.RCAConfig` | Runtime config node |

Other reads: CDF Files API (content for PDF/image/TIFF/`.msg` previews), time series datapoints API (chart previews), `/ai/agents/byids`, agent chat API, user profiles (`profiles.me()`).

### 8.2 Writes

Industrial Canvas nodes and edges into `canvas.instanceSpace` and one solution-tag upsert into `solutionTag.instanceSpace`. Nothing else is written; the app never writes to the config space.

### 8.3 Required capabilities

| Capability | Scope |
|---|---|
| `dataModels:read` | `dm_sol_rca_app`, `cdf_cdm`, `cdf_idm`, `cdf_industrial_canvas`, `cdf_apps_shared`, `cdf_cdm_units`, plus custom schema spaces |
| `dataModelInstances:read` | `inst_rca_app_config`, all operational instance spaces, canvas and solution-tag instance spaces |
| `dataModelInstances:write` | Canvas and solution-tag instance spaces (end users); `inst_rca_app_config` (config editors/deploy identity only) |
| `agents:read`, `agents:run` | The two agent external ids |
| `agents:write` | Deploy identity only |
| `files:read`, `timeSeries:read` | Covering operational data |
| `userProfiles:read` | Project members |

### 8.4 Rules every CDF call follows

- Use the SDK; get project/base URL/token from `HostAppAPI`/`CogniteClient`.
- Run through `cdfTaskRunner` (concurrency-limited; 429 retries are handled by the Cognite SDK).
- Paginate with bounded loops and record caps.
- Prefix/autocomplete uses `instances.search`; dates in filters are ISO strings.
- Nested filters on array relations or custom views are avoided; fetch then filter client-side.

---

## 9. Evidence registry and extension points

### 9.1 Registry

`src/services/dataRetrievalTypes.ts` `DATA_RETRIEVAL_REF_RESOURCE_DEFS` is the source of truth for evidence types (files, time series, work orders, notifications). Each row defines `id` (key on `ParsedEvidence`), `agentJsonKey`, `instanceKind`, `cdfSourceRefType`, `feedsRca`, `tab` (`label`, `icon`), and, when `feedsRca`, `rcaPrompt` (`sourceRefLinkLabel`, `sourceRefDisplayHint`). `ParsedEvidenceRefs` is derived directly as `Record<DataRetrievalRefResourceId, InstanceRef[]>`. Related assets use `RELATED_ENTITIES_AGENT_DEF` and `RELATED_ENTITY_TYPE_DEFS` (`relatedAssets.ts`).

The registry drives automatically: empty evidence/removal maps, agent JSON parsing, the retrieval prompt's bucket list, enrichment, Data Retrieval tabs, RCA source-ref validation, and RCA prompt labels.

### 9.2 Adding an evidence type

1. Add a registry row, and the matching fields on `ParsedEvidenceRefs` and `EnrichedEvidenceRefs`.
2. Add view coordinates and `viewMappings` to `rca_config.Node.yaml`, `default.config.yaml`, `src/app-config/schema.ts`, and `src/__mocks__/app-config.fixture.json`.
3. Add UI metadata in `src/services/cdfViews.ts` (`VIEW_UI`; extend `InstanceKind`, `INSTANCE_RETRIEVAL_KEYS`, `CANVAS_VIEW_KEYS`, `INSTANCE_PREVIEW_VIEW_KEYS` if the kind is new). A type that reuses an existing `instanceKind` needs only the registry row and ref-list fields.
4. Update `agents/agent_rca_data_retrieval.Agent.yaml` to emit the new JSON bucket, then redeploy.
5. Add tests: `dataRetrievalTypes.test.ts`, `toolkit-drift.test.ts`, and `enrichEvidence.test.ts` / `evidenceRetrievalAgent.test.ts` as needed. Update this spec (§8, §9).

Only `instanceKind: 'file'` has extra enrichment (file category resolution, `mimeType` as description fallback).

### 9.3 Adding a related entity type

Add a row to `RELATED_ENTITY_TYPE_DEFS` (`entityType`, `agentTypes`, `nestedJsonKeys`, `relatedAssetInstanceType`, optional `cdfSourceRefType`), update the agent to emit it, and extend `relatedAssets.test.ts` and `dataRetrievalTypes.test.ts`.

### 9.4 Adding an intake starting-point type

1. Configure the view on `RCAConfig` (`dataModel.views`, `viewMappings.<key>.intakeSelection`) and ensure `VIEW_UI` and `INTAKE_SELECTION_KEYS` in `cdfViews.ts` include the kind (`badgeVariant`, `clearLabel`, `searchSectionLabel`, optional `formatDetail`/`formatSubDetail`).
2. If it needs a new badge color/icon, add a variant in `sourceRefBadgeStyles.ts`.
3. Add a search service and mapper, extend `useIntakeEntrySearch.ts` (`IntakeEntrySearchResult`) and `src/types/startingPoint.ts` (plus `investigationSessionKey.ts` if it joins session identity).
4. Add a fields adapter in `intakeSelection.ts`; render with `SelectionDetailBadge`.
5. Add tests and update this spec (§4.2).

### 9.5 Adding a session identity field

Add a row to `STARTING_POINT_IDENTITY_DEFS` (`scalar` or `instanceRef` with `sessionSegmentId`), the matching `IntakeIdentity` keys (`_identityRegistrySyncCheck` must pass), wire `startingPointToIdentity` in `investigationNavigation.ts`, bump `INVESTIGATION_SESSION_SCHEMA_VERSION` if the key format changes, and extend `investigationSessionKey.test.ts`.

---

## 10. Non-functional requirements

### 10.1 Quality gates

Done means all of these pass (see [AGENTS.md](AGENTS.md)): `npm run type-check`, `npm run lint` (Biome), `npm run lint:aura` (ESLint `aura/no-overriding-styles`), `npm run format:check`, `npm test` (Vitest), `npm run test:coverage` (v8, thresholds in `vitest.config.ts`), `npm run build`. Every module with logic has a co-located `*.test.ts(x)`.

### 10.2 Accessibility and UX

- Loading and busy states use `role=status` / `aria-live`; errors use `role=alert`.
- The workflow bar exposes `aria-current="step"` and a labelled progressbar.
- Resizable panels are keyboard-resizable.
- Panning a zoomed PDF/image uses middle-drag, touch, or wheel; dedicated keyboard pan buttons are not provided.
- UI uses Aura components via per-component subpath imports. No `!important` overrides.

### 10.3 Known limitations

| Limitation | Detail |
|---|---|
| Single install per project | Two installs of the module in one CDF project are not supported (fixed config location) |
| Config location is fixed | Renaming `dm_sol_rca_app`, `inst_rca_app_config`, `RCAConfig_SOL`, `RCAConfig`, or `rca_config` requires an app release |
| Branding and theme | Compiled at build time |
| ISO 14224 data | Static, bundled; five equipment classes |
| Canvas ACLs | No pre-flight check; errors at export time |
| Fusion hosts | Org detection matches `fusion.hostSuffix`; custom/private-link hosts need `fusion.hostSuffix` or `fusion.fallbackOrganization` |
| Fonts | Loaded from Google Fonts |
| `.msg` parsing | Uses `@kenjiuno/msgreader-web-ng` `0.3.0-alpha1` (pre-release) |
| Retrieval caps | 50 per bucket, 15 related entities |

### 10.4 Security and privacy

- No secrets, project names, or customer identifiers in source. The `app.json` `deployments` block must hold placeholders when committed.
- Outlook `.msg` HTML is sanitized with DOMPurify before render.
- Canvas links open with `noopener`.
- The config space is read-only for end users; keep it out of write grants.

---

## 11. Source map

| Area | Location |
|---|---|
| Shell and gates | `src/App.tsx`, `src/app-config/`, `src/components/layout/` |
| Navigation and persistence | `src/contexts/Navigation*`, `src/hooks/useNavigation*`, `src/services/navigationSessionStore.ts`, `src/services/investigationSessionStore.ts`, `src/services/investigationSessionKey.ts` |
| Pages | `src/pages/` (`LandingPage`, `IncidentIntake`, `EquipmentOverview`, `DataRetrieval`, `RCAAnalysis`, `ReportGeneration`) with ViewModels in `src/hooks/use*ViewModel.ts` |
| Intake | `src/services/{assetSearch,notificationSearch,instancesSearch,intakeSelection,resolveIntakeAsset}.ts`, `src/components/incident/` |
| Evidence | `src/services/{dataRetrievalTypes,evidenceRetrievalAgent,enrichEvidence,relatedAssets}.ts`, `src/components/evidence/` |
| RCA and agents | `src/services/rcaAnalysisAgent.ts`, `src/services/agent/`, `src/stores/causeMapStore.ts`, `src/components/rca/`, `src/assets/merged_cause_maps.json` |
| Ask Atlas | `src/services/{openAskAtlasPaia,registerRcaAgentServer,rcaAgentResources,rcaPaia*}.ts`, `src/hooks/useAskAtlasPaia.ts` |
| Views and UI metadata | `src/services/cdfViews.ts`, `src/services/views.ts` |
| Canvas export | `src/services/populateRcaCanvas.ts`, `src/services/rcaCanvas*.ts`, `src/hooks/useRcaCanvasExportViewModel.ts`, `src/canvas-builder/` |
| File viewers | `src/cognite-file-viewer/` |
| ISO 14224 | `src/data/iso14224Reference.ts`, `src/components/equipment/` |
| Toolkit module | `module.toml`, `default.config.yaml`, `data_modeling/`, `agents/` |

---

## 12. Open items

None currently.
