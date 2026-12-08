# Root Cause Analysis — Product Requirements Document

**Version:** 0.1.0  
**Last updated:** December 2026  
**Platform:** Cognite Flows (embedded in Cognite Fusion)

---

## 1. Overview

**Root Cause Analysis** (Flows external id: `root-cause-analysis`) is an AI-assisted root cause analysis application for industrial equipment failures. A reliability engineer selects an asset (or starts from a maintenance notification), gathers operational evidence from Cognite Data Fusion (CDF), runs an ISO 14224-oriented AI draft analysis with a live cause-map walk, and exports findings as a printable PDF report or Industrial Canvas.

> Behavior, contracts, and CDF touchpoints are specified in [SPEC.md](SPEC.md). This document covers the *why*: users, goals, scope, and success metrics.

Without this tool, engineers must manually search CDF for files, time series, notifications, and work orders; cross-reference ISO reliability taxonomies; and write RCA reports from scratch. Root Cause Analysis replaces that fragmented workflow with a guided four-step investigation that grounds AI output in curated CDF evidence.

---

## 2. Target Users

| Persona | Role | Primary need |
|---|---|---|
| **Reliability engineer** | Day-to-day investigator | Start from an asset or notification, gather evidence, review AI draft RCA |
| **Maintenance planner** | Operations / planning | Understand failure context and export shareable reports |
| **CDF solution architect** | Customer deployment | Retarget views, property mappings, prompts, and agents via the Toolkit module |
| **Platform admin** | CDF / Fusion admin | Deploy the Toolkit module, grant ACLs, verify Industrial Canvas write access |

Users are expected to understand maintenance and asset domains. They do not need CDF API expertise or manual agent prompt authoring.

---

## 3. Problem Statement

A credible equipment RCA requires:

1. Confirming the correct asset and problem context
2. Finding related files, time series, notifications, work orders, and hierarchy assets
3. Framing the failure using ISO 14224 reliability taxonomy
4. Producing a structured analysis with traceable evidence citations
5. Sharing results with stakeholders outside Fusion

These steps span multiple CDF views, AI agents, and export formats. Root Cause Analysis unifies them into one Flows workflow with registry-driven evidence types, one CDF configuration node (`RCAConfig`), and two purpose-built CDF agents.

---

## 4. Goals

- Reduce time from incident intake to a first-pass RCA draft from hours to under 30 minutes
- Ground AI analysis in CDF evidence the engineer can preview, curate, and cite
- Surface ISO 14224 failure-mode and cause-map context during investigation
- Produce shareable artifacts (browser-print PDF and optional Industrial Canvas)
- Serve any CDF project from a single app bundle by reading view references, property mappings, agent IDs, limits, and LLM prompt templates from the `RCAConfig` node deployed by Cognite Toolkit

---

## 5. Non-Goals

- Real-time monitoring or live sensor dashboards (time series *values* are queried by the analysis agent and preview charts on demand)
- Embedded in-app chat panel (the Fusion Ask Atlas sidebar is used for follow-up instead)
- Server-side PDF generation (uses browser print)
- LIMS sample results in the shipped configuration (`limsSamplePoint` and `limsResult` are optional views on `RCAConfig`, omitted by default)
- Bulk or scheduled RCA runs across many assets
- Creating or editing ISO 14224 reference data in CDF (bundled static reference in the app)

---

## 6. Investigation Workflow

### 6.1 Landing and intake (pre-workflow)

**Purpose:** Start a new investigation with asset/notification context and a problem description.

**Acceptance criteria:**

- Landing page offers **New Investigation** as the primary entry path
- A single unified search box queries the configured asset view (full-text) and notification view (prefix on `externalId` and `name`) with 300 ms debounce and a minimum of two characters
- Selecting a notification prefills the problem description (title, description, date) and resolves the linked asset when present
- **Start investigation** is disabled until an asset is resolved and the problem description is non-empty
- On start, the four-step workflow begins with `StartingPointData` carried through navigation state

### 6.2 Step 1 — Equipment Overview

**Purpose:** Confirm the primary asset, review properties, and orient with ISO 14224 reference panels.

**Acceptance criteria:**

- Asset name, external ID, problem description, and optional notification context are visible
- Scalar asset properties render in a label-value layout; complex values are omitted
- ISO 14224 panels show equipment class, failure modes, mode–mechanism matrix, and annex tables (bundled static data)
- **Start data retrieval** navigates to step 2 when the asset is resolved
- **Change equipment or problem** opens a modal; if evidence or RCA exists, a confirmation warns that progress may be discarded

### 6.3 Step 2 — Data Retrieval

**Purpose:** Automatically gather and curate evidence for the primary asset using the configured data retrieval agent (`agent_rca_data_retrieval` by default).

**Acceptance criteria:**

- On load, the app calls `config.agents.dataRetrievalExternalId` with the primary asset and problem description
- Agent returns JSON buckets: `files`, `time_series`, `notifications`, `work_orders`, `related_assets` (capped per agent instructions)
- Registry-driven tabs show counts; engineers can preview instances and remove items from the curated set
- Removed items are hidden by default with an optional **Show all evidence** control
- **Continue to RCA analysis** advances to step 3; when a saved RCA exists for the same investigation, the primary button resumes it and a dropdown offers **Re-run RCA analysis**
- Both configured agents (`agent_rca_data_retrieval`, `agent_rca_analysis`) MUST exist in CDF before the workflow is shown; missing agents block the app with retry

### 6.4 Step 3 — RCA Analysis

**Purpose:** Produce an AI draft RCA with a live ISO 14224 cause-map walk.

**Acceptance criteria:**

- Fresh navigation triggers automatic draft generation via `config.agents.rcaAnalysisExternalId` (`agent_rca_analysis` by default)
- Draft renders as markdown with sections: executive summary, failure mode hypothesis, evidence review, root cause analyses (5-whys tables), recommendations
- During generation, `navigate_cause_map` client tool calls animate cause-map levels in the sidebar
- `cdf-source-ref` links in the draft open evidence previews when refs are in the curated cache (lazy CDF resolution otherwise)
- Completed draft is cached per investigation session key (asset + optional notification + problem description)
- **Ask Atlas** (inside Fusion) opens PAIA with `config.agents.rcaAnalysisExternalId`, seeding the report once per investigation session via `<resourceServerUri>://rca-draft`
- **Export & share RCA** navigates to step 4 when generation succeeds

### 6.5 Step 4 — Report Export

**Purpose:** Preview and share the investigation report.

**Acceptance criteria:**

- Report header includes asset identity and problem description; body renders cached RCA markdown
- **Download PDF** invokes `window.print()` with print styles that hide app chrome
- **Open in Industrial Canvas** builds a canvas with incident summary, 5-whys pathways, notification timeline, and primary asset section (see §8)
- Missing RCA cache shows guidance to return to RCA Analysis
- Investigations survive a page reload: the current page and starting point are restored from session storage, and evidence and the RCA draft from IndexedDB (last 10 investigations kept)

---

## 7. AI Integration

### 7.1 Agent slots

Two CDF AI agents are required. External IDs and shared view/data-model variables are aligned across `default.config.yaml`, `data_modeling/rca_config.Node.yaml`, and `agents/*.Agent.yaml` (enforced by `src/app-config/toolkit-drift.test.ts`).

| Slot | Default External ID | Role |
|---|---|---|
| Data retrieval | `agent_rca_data_retrieval` | Query-only evidence gathering (no Python tools) |
| RCA analysis | `agent_rca_analysis` | Draft RCA with `navigate_cause_map` client tool, document ask, and time series datapoint tools |

Agents are deployed via **Cognite Toolkit** (`agents/`). The app verifies both exist on load after loading `rca_config`.

### 7.2 Data retrieval agent

- Uses the **query** tool scoped to the configured Core (`cdf_cdm` / `CogniteCore` / `v1` by default) and Process Industries (`cdf_idm` / `CogniteProcessIndustries` / `v1` by default) data models
- Returns JSON only (files, time series, notifications, work orders, related assets)
- App parses agent output via `DATA_RETRIEVAL_REF_RESOURCE_DEFS`, enriches instances via DMS, and drives UI tabs from the registry

### 7.3 RCA analysis agent

- Programmatic multi-turn chat (not PAIA panel) with registered `navigate_cause_map` client tool
- Prompt templates live in `config.prompts` (`rcaAnalysis*`) with curated evidence sections driven by `RCA_REF_RESOURCE_DEFS` and related assets when present
- Model default in `default.config.yaml`: `cognite/balanced`
- Additional tools: query time series datapoints, ask documents

---

## 8. Industrial Canvas Export

From Report Export, engineers can create an Industrial Canvas that visualizes:

1. **Incident summary** — problem-description sticky, optional intake notification card, and primary asset card
2. **5-whys pathways** — LLM extracts rows from RCA markdown; layout places FDM evidence cards and stickies for present vs missing data
3. **Notification timeline** — horizontal notification cards (oldest → newest)
4. **Primary asset section** — asset/equipment boxes with linked files and time series

**Requirements:**

- Industrial Canvas model present (`canvas.schemaSpace`, default `cdf_industrial_canvas`)
- Write access to `canvas.instanceSpace` (default `IndustrialCanvasInstanceSpace`) and `solutionTag.instanceSpace` (default `SolutionTagsInstanceSpace`)
- Evidence from the investigation session cache (`ParsedEvidence`)

---

## 9. Data Model Requirements

The module deploys its own configuration model (`dm_sol_rca_app` / `RCAConfig_SOL` and `inst_rca_app_config` / `rca_config`) and reads operational data from configured CDF views.

### 9.1 Operational views read (shipped defaults)

| Logical use | View | Space | Version |
|---|---|---|---|
| Primary asset & equipment-like children | `CogniteAsset` | `cdf_cdm` | `v1` |
| Files | `CogniteFile` | `cdf_cdm` | `v1` |
| File categories | `CogniteFileCategory` | `cdf_cdm` | `v1` |
| Time series | `CogniteTimeSeries` | `cdf_cdm` | `v1` |
| Diagram annotations | `CogniteDiagramAnnotation` | `cdf_cdm` | `v1` |
| Notifications | `CogniteNotification` | `cdf_idm` | `v1` |
| Work orders | `CogniteMaintenanceOrder` | `cdf_idm` | `v1` |

### 9.2 Relationships expected (shipped defaults)

- `CogniteFile.assets[]` and `CogniteTimeSeries.assets[]` linked to the primary asset
- `CogniteNotification.asset` (single direct relation) pointing at the asset
- Work orders (`CogniteMaintenanceOrder.assets[]`, list direct relation) containing the asset ref

### 9.3 Industrial Canvas (export only)

| Component | Default Space |
|---|---|
| Canvas schema | `cdf_industrial_canvas` |
| Created canvas instances | `IndustrialCanvasInstanceSpace` |
| Solution tags | `SolutionTagsInstanceSpace` |

View coordinates and property mappings live on the `RCAConfig` node (`data_modeling/rca_config.Node.yaml` and `default.config.yaml`) and are merged with code-side UI metadata in `src/services/views.ts` and `src/services/cdfViews.ts`. Retarget customer-specific views on the config node and redeploy the Toolkit module — no TypeScript rebuild is required.

---

## 10. Configuration

### 10.1 Config node (`inst_rca_app_config` / `rca_config`)

Loaded and validated at startup by `src/app-config/` (`AppConfigGate` + Zod `z.strictObject` schemas in `src/app-config/schema.ts`). Holds `dataModel.views`, `viewMappings`, `agents`, `canvas`, `solutionTag`, `fusion`, `cluster`, `limits`, and `prompts`.

### 10.2 `app.json`

| Field | Purpose |
|---|---|
| `name`, `description`, `externalId`, `versionTag`, `infra` | Fusion app metadata and session-storage namespace |
| `deployments[]` | Placeholder CLI deployment target (`ORG`, `PROJECT`, `BASE_URL`, `CLIENT_ID`, `SECRET_NAME`); not read at runtime |

### 10.3 Branding

`src/config/branding.ts` — product name, tagline, landing copy, logo imports. Logo sizing in `src/components/layout/Navigation.tsx`.

### 10.4 Evidence type registry

`src/services/dataRetrievalTypes.ts` — source of truth for evidence buckets, preview tabs, and RCA prompt sections. See [SPEC.md §9](SPEC.md#9-evidence-registry-and-extension-points) for the extension checklist.

---

## 11. Key Constraints and Limitations

| Constraint | Detail |
|---|---|
| Config & agent gates | Workflow is gated on a valid `rca_config` node (`AppConfigGate`) and both configured agents existing (`AgentAvailabilityGate`) |
| Query-only retrieval | Data retrieval agent has no Python tools; enrichment happens in the app |
| Evidence caps | Agent instructions cap files/time series/notifications/work orders at 50 each; related assets at 15; catalog and DMS limits are configured in `config.limits` |
| ISO 14224 coverage | Bundled profiles for pump, compressor, turbine, heat exchanger, vessel/separator; fallback UI for unknown classes |
| Canvas write errors | Permission failures surface at export time; no pre-flight ACL check |
| Branding & theme | Compiled at build time; changing logos or theme tokens requires a bundle rebuild |

---

## 12. Technology Stack

| Layer | Technology |
|---|---|
| Framework | React 19, TypeScript 7, Vite 8 |
| Styling | Tailwind CSS v4, Aura UI (`@cognite/aura` subpath imports) |
| State & validation | React context (`NavigationProvider`, `AppConfigProvider`), TanStack React Query, Zod (`z.strictObject`) |
| CDF integration | `@cognite/sdk`, `@cognite/app-sdk` |
| Toolkit resources | Cognite Toolkit module (`module.toml`, `default.config.yaml`, `data_modeling/`, `agents/`) |
| Canvas export | Vendored `src/canvas-builder/` + `populateRcaCanvas` pipeline |
| Testing | Vitest, React Testing Library |
| Linting & formatting | Biome + ESLint (`aura/no-overriding-styles`) |

---

## 13. Success Metrics

- Engineer can complete intake → equipment overview → data retrieval in under 10 minutes when CDF data is populated
- AI draft RCA includes structured 5-whys tables and clickable `cdf-source-ref` citations for curated evidence
- Printable PDF produced in one action from Report Export
- Industrial Canvas created with notification timeline and asset section when export is used
- New project onboarding achievable by following `README.md` and deploying the Toolkit module without rebuilding the app bundle

---

## 14. Glossary

| Term | Definition |
|---|---|
| **CDF** | Cognite Data Fusion |
| **CDM** | Cognite Core Data Model (`cdf_cdm`) |
| **IDM** | Cognite Process Industries data model (`cdf_idm`) |
| **Flows** | Cognite framework for apps embedded in Fusion |
| **RCAConfig** | Per-project configuration container, view, and node (`inst_rca_app_config` / `rca_config`) |
| **Evidence corpus** | Curated set of file, time series, notification, and work order refs after data retrieval |
| **Cause map** | ISO 14224 hierarchy navigated via `navigate_cause_map` during RCA generation |
| **cdf-source-ref** | Pseudo-URL scheme in RCA markdown linking to CDF instances for in-app preview |
| **Registry** | `DATA_RETRIEVAL_REF_RESOURCE_DEFS` driving parsing, tabs, enrichment, and RCA prompts |

---

## 15. Related Documentation

- Module setup, configuration, deployment, and troubleshooting: [README.md](README.md)
- Certification brief: [App-Brief.md](App-Brief.md)
- Coding conventions: [AGENTS.md](AGENTS.md)
- Application specification (behavior, contracts, CDF touchpoints): [SPEC.md](SPEC.md)
- Adding an evidence type: [SPEC.md §9.2](SPEC.md#92-adding-an-evidence-type)
