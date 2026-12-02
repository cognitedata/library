# Feature Specification: Data Retrieval

**Feature Branch**: `004-data-retrieval`  
**Created**: 2026-07-07  
**Status**: Done  
**Input**: Gather files, time series, notifications, work orders, and related assets for the primary asset using the `agent_rca_data_retrieval` CDF agent (query tool only).

## User Scenarios & Testing

### User Story 1 — Automatically gather evidence (Priority: P1)

As a reliability engineer, I want the system to retrieve related files, time series, notifications, and work orders for my primary asset, so that RCA analysis is grounded in operational evidence.

**Independent Test**: Arrive from Equipment Overview, wait for retrieval to complete, and verify Files, Time Series, Notifications, Work Orders, and Assets tabs show content or explicit empty states.

**Acceptance Scenarios**:

1. **Given** a resolved primary asset, **When** Data Retrieval loads, **Then** the configured data retrieval agent (`agent_rca_data_retrieval` by default) runs automatically with progress feedback.  
2. **Given** successful retrieval, **When** results render, **Then** registry-driven tabs appear with counts for each evidence type.  
3. **Given** retrieval fails, **When** the error state renders, **Then** retry is offered without losing session context.

### User Story 3 — Curate evidence before RCA (Priority: P2)

As a reliability engineer, I want removed evidence hidden by default with an optional reveal, so that the workbench stays focused on what will feed RCA analysis.

**Acceptance Scenarios**:

1. **Given** the engineer has removed one or more evidence items in the active tab, **When** Data Retrieval renders, **Then** removed items are hidden by default and a distinct **Show all evidence** control appears inside that tab.
2. **Given** the active tab has no removed items, **When** Data Retrieval renders, **Then** no show/hide removed control is shown for that tab.
3. **Given** evidence has loaded, **When** the page header renders, **Then** **Continue to RCA analysis** is right-aligned in the same header box as **Data retrieval**, separate from the evidence-type button bar.
4. **Given** a saved RCA draft exists for this investigation, **When** the engineer opens the continue control, **Then** a split button offers **Use cached RCA** alongside the primary fresh run (same pattern as **Start data retrieval** on Equipment Overview).
5. **Given** files are grouped by category, **When** Data Retrieval renders, **Then** each category is an expandable accordion section that starts open and remains open when files are removed from RCA.
6. **Given** files are grouped by category, **When** the engineer toggles a category’s inclusion control, **Then** all currently included or excluded files in that category are updated together, and a partially curated category shows a selected/total count.
7. **Given** any evidence tab contains items, **When** the engineer toggles its select-all checkbox, **Then** every item in that tab is included in or excluded from the RCA in one action, with an indeterminate state and selected/total count (for example, **3/4**) when only some items are included; hovering the count explains how many items feed the root cause analysis.

---

### User Story 2 — Proceed to RCA analysis (Priority: P1)

As a reliability engineer, I want to continue when evidence gathering completes, so that I can run draft RCA on step 3.

**Acceptance Scenarios**:

1. **Given** retrieval has completed (including zero items), **When** the engineer chooses **Continue to RCA analysis**, **Then** they navigate to step 3 with a fresh RCA run unless they explicitly chose cached RCA from the split menu.

### Edge Cases

- On app load, **both** configured agents (`agent_rca_data_retrieval`, `agent_rca_analysis` by default, from `config.agents`) MUST be verified in CDF before the workflow is shown; missing agents display a blocking error with retry.  
- Agent returns empty arrays — tabs show empty states; engineer can still proceed.  
- Agent JSON is wrapped in markdown — parser extracts the JSON object.  
- Agent external ID missing or invalid on the `RCAConfig` node (`inst_rca_app_config` / `rca_config`) — `AppConfigGate` blocks startup with a validation setup screen.

## Requirements

### Functional Requirements

- **FR-001**: Data Retrieval MUST call the CDF agent configured at `config.agents.dataRetrievalExternalId` (default `agent_rca_data_retrieval`, matching `agents/agent_rca_data_retrieval.Agent.yaml`).  
- **FR-002**: The agent MUST use only the **query** tool (no Python tools) scoped to the configured Core and Process Industries data models (`cdf_cdm` / `CogniteCore` / `v1` and `cdf_idm` / `CogniteProcessIndustries` / `v1` by default).  
- **FR-003**: The app MUST parse agent JSON via `DATA_RETRIEVAL_REF_RESOURCE_DEFS` into `ParsedEvidence` (`files`, `time_series`, `notifications`, `work_orders`) plus `related_assets` mapped to `assets`.  
- **FR-004**: The UI MUST show loading, error, and success states with registry-driven tab counts.  
- **FR-005**: Agent definitions MUST live under `agents/` with `externalId` variables matching `default.config.yaml` and `data_modeling/rca_config.Node.yaml`.  
- **FR-006**: Instance previews MUST support files, time series, notifications, work orders, and related assets.
- **FR-007**: The page header MUST show the investigation starting point: primary asset (name and external ID), optional intake notification (title and external ID), and problem description when provided.

### CDF Data — Agent scope

| View | Space | Version |
|------|-------|---------|
| `CogniteAsset` | `cdf_cdm` | `v1` |
| `CogniteFile` | `cdf_cdm` | `v1` |
| `CogniteTimeSeries` | `cdf_cdm` | `v1` |
| `CogniteNotification` | `cdf_idm` | `v1` |
| `CogniteMaintenanceOrder` | `cdf_idm` | `v1` |

**Query plan (agent instructions):** retrieval is a fixed one-hop graph crawl. Use `list_instances` / `retrieve_instances` only — never `search_instances`. Reverse lookups on list relations (`CogniteFile.assets`, `CogniteTimeSeries.assets`, `CogniteMaintenanceOrder.assets`) MUST use `containsAny`, not `equals`. Single-relation fields (`CogniteNotification.asset`, `CogniteAsset.parent`) use `equals`.

Caps: files **50**; related entities **15** after merge; time series **50**; notifications **50**; work orders **50**. Under the cap, return the full set; over the cap, take the first N after deterministic sorting:
- Files: `externalId` ascending.
- Time series: `name` ascending, tie-breaker `externalId` ascending.
- Notifications and work orders: `sourceCreatedTime` descending (nulls last), tie-breaker `externalId` ascending.
- Never filter or rank any bucket by problem-description text; downstream RCA analysis evaluates relevance.

**Related assets (mandatory):** parent of the primary (from retrieve) and child CogniteAsset whose `parent` equals the primary. Return those children with logical type `equipment`. Never include the primary. Never siblings or further hops. Merge order: parent, then equipment-like children. Empty arrays are valid when a hop has no hits.

See `agents/agent_rca_data_retrieval.Agent.yaml`.

### Registry

Evidence ref types (files, time series, work orders, notifications) are declared in `src/services/dataRetrievalTypes.ts` as `DATA_RETRIEVAL_REF_RESOURCE_DEFS`. The registry is the source of truth for:

- Agent JSON bucket names (`agentJsonKey`)
- In-app cache keys (`id` on `ParsedEvidence`)
- CDF source-ref URL segments (`cdfSourceRefType`)
- Instance preview tabs (`preview.tabKind`)
- Whether the type feeds RCA analysis (`feedsRca`)
- RCA prompt section labels and source-ref link hints (`rcaPrompt`, when `feedsRca`)

**Related hierarchy entities** (`assets` on `ParsedEvidence`) are driven by `RELATED_ENTITIES_AGENT_DEF` in `dataRetrievalTypes.ts`. The agent JSON key is `related_entities` (legacy `related_assets` accepted). Parsing delegates to `parseRelatedAssetsFromAgentPayload` / `hydrateRelatedAssetRefs` in `relatedAssets.ts`, which loops `RELATED_ENTITY_TYPE_DEFS` for agent type strings and nested payload keys.

Compile-time checks in `dataRetrievalTypes.ts`:

- `_registrySyncCheck` — registry `id` values must match `ParsedEvidenceRefs` / `EnrichedEvidenceRefs` exactly
- `_instanceKindSyncCheck` — every registry `instanceKind` must be assignable to `InstanceKind` (`cdfViews.ts`)

Parsing (`parseEvidenceAgentPayload` in `dataRetrievalTypes.ts`) and enrichment ref lists (`enrichEvidence.ts` → `enrichParsedRefs`) loop the registry automatically. `evidenceRetrievalAgent.ts` is orchestration only (`callEvidenceRetrievalAgent`, `buildEvidenceRetrievalPrompt`).

**Session identity** — Investigation session keys are built from `STARTING_POINT_IDENTITY_DEFS` in `investigationSessionKey.ts`. v1 rows: `problemDescription` (scalar), `asset` (required instance ref), `notification` (optional instance ref). Key prefix format: sorted `segment:space:externalId` pairs joined with `|`, then `|id:<hash>` (e.g. `asset:asset-sp:PUMP-01|id:abc`). `INVESTIGATION_SESSION_SCHEMA_VERSION` bumps when the key format changes.

#### Adding a registry evidence type (checklist)

1. **Registry row** — Add an entry to `DATA_RETRIEVAL_REF_RESOURCE_DEFS_CONST` in `src/services/dataRetrievalTypes.ts`:
   - `id` — key on `ParsedEvidence` (camelCase plural, e.g. `workOrders`)
   - `agentJsonKey` — snake_case key in agent JSON (e.g. `work_orders`)
   - `instanceKind` — must match `InstanceKind` and `INSTANCE_RETRIEVAL_KEYS` (`cdfViews.ts`)
   - `cdfSourceRefType` — segment in `cdf-source-ref` URLs; extend `CdfSourceRefType` if new
   - `feedsRca` — `true` when RCA analysis should receive this bucket
   - `preview` — tab and preview tier (`instance` | `custom`; optional `customPluginId`: `file` | `chart`)
   - `rcaPrompt` — (when `feedsRca`) `sectionLabel`, `sourceRefLinkLabel`, `sourceRefDisplayHint` for `rcaAnalysisAgent` source-ref blocks

2. **Parsed / enriched shapes** — Add the same `id` field to `ParsedEvidenceRefs` and `EnrichedEvidenceRefs` in `dataRetrievalTypes.ts`. The `_registrySyncCheck` assertion must still pass.

3. **CDF view and config node** — Add the view coordinates and `viewMappings` entry to `data_modeling/rca_config.Node.yaml`, `default.config.yaml`, `src/app-config/schema.ts`, and `src/__mocks__/app-config.fixture.json`, then register UI metadata in `src/services/cdfViews.ts` (`VIEW_UI` and the lookup key lists `INSTANCE_RETRIEVAL_KEYS`, `CANVAS_VIEW_KEYS`, `PREVIEW_VIEW_KEYS`, `INSTANCE_PREVIEW_VIEW_KEYS` as needed).

4. **`InstanceKind` and retrieval** — If the type maps to a **new** Cognite view kind:
   - Extend `InstanceKind` and `INSTANCE_RETRIEVAL_KEYS` in `src/services/cdfViews.ts` and add its `instanceKind` to `VIEW_UI`
   - `enrichEvidence` → `enrichRefList` will call `fetchInstanceDetails` via `def.instanceKind` with no extra wiring

   If the type reuses an existing `instanceKind` (same CDF view family), only the registry row and ref list fields are required.

5. **File-specific enrichment** — Only `instanceKind: 'file'` has extra post-processing in `enrichRefList()`:
   - `fetchInstanceDetails('file')` resolves file categories and Cognite file view properties
   - `enrichRefList` falls back to `mimeType` as `description` when CDF has no description  
   New types do **not** need this unless you add similar special handling for their kind.

6. **Agent** — Update `agents/agent_rca_data_retrieval.Agent.yaml` so the agent knows to populate the new JSON bucket. `buildEvidenceRetrievalPrompt()` already lists buckets from the registry.

7. **Tests** — Extend `dataRetrievalTypes.test.ts` and, when behavior is non-trivial, `enrichEvidence.test.ts` / `evidenceRetrievalAgent.test.ts`.

#### What updates automatically from the registry

| Area | Module |
|------|--------|
| Empty evidence / removal maps | `createEmptyParsedEvidence`, `createEmptyRemovedFromDataRetrieval` |
| Agent JSON parsing | `parseEvidenceAgentPayload` (`dataRetrievalTypes.ts`) |
| Agent prompt bucket list | `buildEvidenceRetrievalPrompt` → `buildEvidenceRetrievalBucketPromptLines` |
| Enrichment of ref lists | `enrichParsedRefs` |
| Data Retrieval tabs (when `preview.tabKind` set) | `DATA_RETRIEVAL_TAB_KINDS` |
| RCA source-ref validation (when `feedsRca`) | `RCA_REF_RESOURCE_DEFS`, `SourceRefLink` |
| RCA prompt labels (when `feedsRca`) | `rcaPrompt` on registry rows → `buildSourceReferencingBlock` |

#### Adding a related entity type (checklist)

1. **Entity type row** — Add to `RELATED_ENTITY_TYPE_DEFS` in `relatedAssets.ts`:
   - `entityType` — internal id (`asset`, `equipment`, `floc`, `equipmentTag`, …)
   - `agentTypes` — accepted agent JSON `type` strings
   - `nestedJsonKeys` — alternate grouped payload keys (e.g. `functional_locations`)
   - `relatedAssetInstanceType` — maps to `getRelatedAssetView()` key (`asset` | `equipment`)
   - `cdfSourceRefType` — optional future `SourceRefLink` segment

2. **Agent** — Update `agents/agent_rca_data_retrieval.Agent.yaml` to emit the new type in `related_entities`.

3. **Tests** — Extend `relatedAssets.test.ts` and `dataRetrievalTypes.test.ts` (`parseEvidenceAgentPayload`).

#### Related assets bucket

The agent MUST always attempt the three one-hop lookups above. Related assets live on `ParsedEvidence.assets`. RCA analysis may cite them with cdf-source-ref URLs:

- `https://cdf-source-ref/asset/<space>/<externalId>` — CogniteAsset (including functional locations)
- `https://cdf-source-ref/equipment/<space>/<externalId>` — equipment-like CogniteAsset (shipped Cognite Core mapping)

`SourceRefLink` validates against the primary asset plus `evidence.assets`. Missing refs are resolved lazily via `useSourceRefResolver` → `resolveRelatedAssetSourceRef` (typed view, then alternate view fallback) and merged into the session evidence cache.

#### Adding a session identity field (checklist)

1. **Identity row** — Add to `STARTING_POINT_IDENTITY_DEFS` in `investigationSessionKey.ts` (`scalar` or `instanceRef` with `sessionSegmentId`).
2. **IntakeIdentity** — Add matching optional/required keys; `_identityRegistrySyncCheck` must pass.
3. **Starting point mapping** — Wire `startingPointToIdentity` in `investigationNavigation.ts`.
4. **Schema version** — Bump `INVESTIGATION_SESSION_SCHEMA_VERSION` if key prefix format changes.
5. **Tests** — Extend `investigationSessionKey.test.ts`.

#### LIMS (non-registry, deferred)

LIMS sample points and results are **not** in `DATA_RETRIEVAL_REF_RESOURCE_DEFS` yet. Canvas/catalog code already expects `limsSamplePoints` and `limsResults` on `CachedSourceRefs` (`useCachedSourceRefs.ts`) and `LimsCatalogInstanceRef.sourceSamplePoint` in `rcaDataCatalog.ts` for grouping results by sample point.

When LIMS is wired into Data Retrieval:

1. **Sample points** — User-selected (or agent-returned) `limsSamplePoint` instances; enrich via `fetchInstanceDetails` with a new `InstanceKind` (`limsSamplePoint` / `limsResult`).
2. **Results** — Not returned by the retrieval agent on first load. When a user adds a sample point, fetch related results and merge into `limsResults`.
3. **`sourceSamplePoint` provenance** — `EnrichedInstance.sourceSamplePoint` is **not** set by `fetchInstanceDetails` / `toEnrichedInstance`. After enriching LIMS result refs, tag each merged result with the parent sample point (`{ space, externalId }`) so `toLimsCatalogRef` and `groupLimsResultsBySamplePoint` can group correctly.

Update this spec and `specs/007-industrial-canvas-export/spec.md` when LIMS moves in scope.

## Assumptions

- Agent is deployed to the target CDF project via CDF Toolkit before runtime use.  
- `CogniteMaintenanceOrder` (work orders bucket) and `CogniteNotification` live in `cdf_idm` (`CogniteProcessIndustries`).
- `CogniteNotification.asset` and `CogniteAsset.parent` are single direct relations; `CogniteMaintenanceOrder.assets` (and file/time-series `assets`) are list direct relations (filter with `containsAny`).
- Problem description is used only to trim time series (cap 25), notifications (cap 50), and work orders (cap 50) when the candidate set exceeds the output cap (up to 100 retrieved per query).
