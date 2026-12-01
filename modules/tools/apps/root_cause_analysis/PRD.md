# Asset RCA (RCA Troubleshooting) — Product Requirements Document

**Version:** 0.0.1  
**Last updated:** July 2026  
**Platform:** Cognite Flows (embedded in Cognite Fusion)  
**Default deployment:** `cog-demos` / `atlas-demo` (Azure East US)

---

## 1. Overview

**Asset RCA** (Flows external id: `rca-troubleshooting`) is an AI-assisted root cause analysis application for industrial equipment failures. A reliability engineer selects an asset (or starts from a maintenance notification), gathers operational evidence from Cognite Data Fusion (CDF), runs an ISO 14224-oriented AI draft analysis with a live cause-map walk, and exports findings as a printable PDF report or Industrial Canvas.

Without this tool, engineers must manually search CDF for files, time series, notifications, and work orders; cross-reference ISO reliability taxonomies; and write RCA reports from scratch. Asset RCA replaces that fragmented workflow with a guided four-step investigation that grounds AI output in curated CDF evidence.

---

## 2. Target Users

| Persona | Role | Primary need |
|---|---|---|
| **Reliability engineer** | Day-to-day investigator | Start from an asset or notification, gather evidence, review AI draft RCA |
| **Maintenance planner** | Operations / planning | Understand failure context and export shareable reports |
| **CDF solution architect** | Customer deployment | Retarget views, branding, and agents for a tenant project |
| **Platform admin** | CDF / Fusion admin | Deploy agents, grant ACLs, verify Industrial Canvas write access |

Users are expected to understand maintenance and asset domains. They do not need CDF API expertise or manual agent prompt authoring.

---

## 3. Problem Statement

A credible equipment RCA requires:

1. Confirming the correct asset and problem context
2. Finding related files, time series, notifications, work orders, and hierarchy assets
3. Framing the failure using ISO 14224 reliability taxonomy
4. Producing a structured analysis with traceable evidence citations
5. Sharing results with stakeholders outside Fusion

These steps span multiple CDF views, AI agents, and export formats. Asset RCA unifies them into one Flows workflow with registry-driven evidence types and two purpose-built CDF agents.

---

## 4. Goals

- Reduce time from incident intake to a first-pass RCA draft from hours to under 30 minutes
- Ground AI analysis in CDF evidence the engineer can preview, curate, and cite
- Surface ISO 14224 failure-mode and cause-map context during investigation
- Produce shareable artifacts (browser-print PDF and optional Industrial Canvas)
- Deploy to a new CDF project by configuring `app.json`, view references, and toolkit agents — no custom data model required for v1

---

## 5. Non-Goals

- Custom enterprise data models in v1 (defaults to Cognite Core `cdf_cdm` and process industries `cdf_idm`)
- Real-time monitoring or live sensor dashboards (time series *values* are queried by the analysis agent on demand; intake focuses on metadata and relationships)
- Embedded in-app chat panel (PAIA sidebar is used for Ask Atlas follow-up instead)
- Session persistence across browser reload (v1 returns to landing on refresh)
- Server-side PDF generation (v1 uses browser print)
- LIMS sample results in v1 (layout hooks exist; evidence type is deferred)
- Bulk or scheduled RCA runs across many assets
- Creating or editing ISO 14224 reference data in CDF (bundled static reference in the app)

---

## 6. Investigation Workflow

### 6.1 Landing and intake (pre-workflow)

**Purpose:** Start a new investigation with asset/notification context and a problem description.

**Acceptance criteria:**

- Landing page offers **New Investigation** as the primary entry path
- A single unified search box queries `CogniteAsset` (full-text) and `CogniteNotification` (prefix on `externalId` and `name`) with 300 ms debounce and a minimum of two characters
- Selecting a notification prefills the problem description (title, description, due date) and resolves the linked asset when present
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

**Purpose:** Automatically gather and curate evidence for the primary asset using the `rca-data-retrieval` agent.

**Acceptance criteria:**

- On load, the app calls `rca-data-retrieval` with the primary asset and problem description
- Agent returns JSON buckets: `files`, `time_series`, `notifications`, `work_orders`, `related_assets` (capped per agent instructions)
- Registry-driven tabs show counts; engineers can preview instances and remove items from the curated set
- Removed items are hidden by default with an optional **Show removed** control
- **Continue to RCA analysis** advances to step 3; a split menu offers **Use cached RCA** when a prior draft exists
- Both configured agents (`rca-data-retrieval`, `rca-analysis`) MUST exist in CDF before the workflow is shown; missing agents block the app with retry

### 6.4 Step 3 — RCA Analysis

**Purpose:** Produce an AI draft RCA with a live ISO 14224 cause-map walk.

**Acceptance criteria:**

- Fresh navigation triggers automatic draft generation via `rca-analysis`
- Draft renders as markdown with sections: executive summary, failure mode hypothesis, evidence review, root cause analyses (5-whys tables), recommendations
- During generation, `navigate_cause_map` client tool calls animate cause-map levels in the sidebar
- `cdf-source-ref` links in the draft open evidence previews when refs are in the curated cache (lazy CDF resolution otherwise)
- Completed draft is cached per investigation session key (asset + optional notification + problem description)
- **Ask Atlas** (inside Fusion) opens PAIA with `rca-analysis`, seeding the report once per investigation session (PBF-style context wrapper)
- **Export & share RCA** navigates to step 4 when generation succeeds

### 6.5 Step 4 — Report Export

**Purpose:** Preview and share the investigation report.

**Acceptance criteria:**

- Report header includes asset identity and problem description; body renders cached RCA markdown
- **Download PDF** invokes `window.print()` with print styles that hide app chrome
- **Create Industrial Canvas** builds a canvas with 5-whys pathways, notification timeline, and primary asset section (see §8)
- Missing RCA cache shows guidance to return to RCA Analysis

---

## 7. AI Integration

### 7.1 Agent slots

Two CDF AI agents are required. Semantic IDs must stay aligned across toolkit YAML, `app.json`, and `src/config/agents.ts`.

| Slot | External ID | Role |
|---|---|---|
| Data retrieval | `rca-data-retrieval` | Query-only evidence gathering (no Python tools) |
| RCA analysis | `rca-analysis` | Draft RCA with `navigate_cause_map` client tool, document ask, and time series datapoint tools |

Agents are deployed via **Cognite Toolkit** (`toolkit/modules/rca_troubleshooting/`). The app verifies both exist on load.

### 7.2 Data retrieval agent

- Uses the **query** tool scoped to Cognite Core (`cdf_cdm` / `CogniteCore` / `v1`) and process industries (`cdf_idm` / `CogniteProcessIndustries` / `v1`)
- Returns JSON only (files, time series, notifications, work orders, related assets)
- App parses agent output via `DATA_RETRIEVAL_REF_RESOURCE_DEFS`, enriches instances via DMS, and drives UI tabs from the registry

### 7.3 RCA analysis agent

- Programmatic multi-turn chat (not PAIA panel) with registered `navigate_cause_map` client tool
- Prompt includes curated evidence sections driven by `RCA_REF_RESOURCE_DEFS` and related assets when present
- Model default in toolkit: `azure/gpt-5.5`
- Additional tools: query time series datapoints, ask documents

---

## 8. Industrial Canvas Export (v1)

From Report Export, engineers can create an Industrial Canvas that visualizes:

1. **5-whys pathways** — LLM extracts rows from RCA markdown; layout places FDM evidence cards and stickies for present vs missing data
2. **Notification timeline** — horizontal notification cards (oldest → newest)
3. **Primary asset section** — asset/equipment boxes with linked files and time series

**Requirements:**

- Industrial Canvas model present (`cdf_industrial_canvas` space)
- Write access to `IndustrialCanvasInstanceSpace` for created canvases
- Evidence from the investigation session cache (`ParsedEvidence`)

**Out of scope:** LIMS, impact incidents, embedded in-app canvas viewer.

---

## 9. Data Model Requirements

The app reads from standard Cognite views. No custom RCA data model is written in v1 (except Industrial Canvas instances on export).

### 9.1 Views read

| Logical use | View | Space | Version |
|---|---|---|---|
| Primary asset | `CogniteAsset` | `cdf_cdm` | `v1` |
| Equipment | `CogniteEquipment` | `cdf_cdm` | `v1` |
| Files | `CogniteFile` | `cdf_cdm` | `v1` |
| File categories | `CogniteFileCategory` | `cdf_cdm` | `v1` |
| Time series | `CogniteTimeSeries` | `cdf_cdm` | `v1` |
| Notifications | `CogniteNotification` | `cdf_idm` | `v1` |
| Work orders | `CogniteMaintenanceOrder` | `cdf_idm` | `v1` |

### 9.2 Relationships expected

- `CogniteFile.assets[]` and `CogniteTimeSeries.assets[]` linked to the primary asset
- `CogniteNotification.asset` (single direct relation) pointing at the asset
- Work orders (`CogniteMaintenanceOrder.assets[]`, list direct relation) containing the asset ref

### 9.3 Industrial Canvas (export only)

| Component | Space |
|---|---|
| Canvas schema | `cdf_industrial_canvas` |
| Created canvas instances | `IndustrialCanvasInstanceSpace` |

View references are centralized in `src/services/views.ts` and `src/services/cdfViews.ts`. Retarget customer-specific notification or work-order views there.

---

## 10. Configuration

### 10.1 `app.json`

| Field | Purpose |
|---|---|
| `name`, `description`, `externalId`, `versionTag` | Fusion app metadata |
| `deployments[]` | Org, CDF project, cluster `baseUrl`, CI credentials |
| `application.defaultAgentIds` | Maps `dataRetrieval` and `rcaAnalysis` slots to agent external IDs |

### 10.2 Branding

`src/config/branding.ts` — product name, tagline, landing copy, logo imports. Logo sizing in `src/components/layout/Navigation.tsx`.

### 10.3 Evidence type registry

`src/services/dataRetrievalTypes.ts` — source of truth for evidence buckets, preview tabs, and RCA prompt sections. See `specs/004-data-retrieval/spec.md` for the extension checklist.

### 10.4 Toolkit

`toolkit/config.dev.yaml` / `config.prod.yaml` — CDF project and module selection for agent deploy. Auth via `toolkit/.env` (from `env.template`).

---

## 11. Key Constraints and Limitations

| Constraint | Detail |
|---|---|
| Agent dependency | Workflow blocked until both agents exist in the target project |
| Query-only retrieval | Data retrieval agent has no Python tools; enrichment happens in the app |
| Evidence caps | Agent instructions cap files/time series/notifications/work orders at 50 each; related assets at 15 |
| No session persistence | Browser reload returns to landing; in-session cache only |
| ISO 14224 coverage | Bundled profiles for pump, compressor, turbine, heat exchanger, vessel/separator; fallback UI for unknown classes |
| Canvas write errors | Permission failures surface at export time; no pre-flight ACL check |
| CDM/IDM defaults | Non-standard view spaces require code changes in `cdfViews.ts` |

---

## 12. Technology Stack

| Layer | Technology |
|---|---|
| Framework | React 18, TypeScript, Vite |
| Styling | Tailwind CSS v4, Aura UI (`@cognite/aura`) |
| State | React context (`NavigationProvider`), TanStack React Query |
| CDF integration | `@cognite/sdk`, `@cognite/app-sdk`, `@cognite/dune` |
| Agents | CDF Toolkit YAML + CDF AI Agents API |
| Canvas export | Ported `work_package_backend` pipeline |
| Testing | Vitest, React Testing Library |
| Linting | ESLint |

---

## 13. Success Metrics

- Engineer can complete intake → equipment overview → data retrieval in under 10 minutes when CDF data is populated
- AI draft RCA includes structured 5-whys tables and clickable `cdf-source-ref` citations for curated evidence
- Printable PDF produced in one action from Report Export
- Industrial Canvas created with notification timeline and asset section when export is used
- New project onboarding achievable by following `SETUP-INSTRUCTIONS.md` without code changes when CDM/IDM defaults apply

---

## 14. Glossary

| Term | Definition |
|---|---|
| **CDF** | Cognite Data Fusion |
| **CDM** | Cognite Core Data Model (`cdf_cdm`) |
| **IDM** | Cognite Process Industries data model (`cdf_idm`) |
| **Flows** | Cognite framework for apps embedded in Fusion |
| **Evidence corpus** | Curated set of file, time series, notification, and work order refs after data retrieval |
| **Cause map** | ISO 14224 hierarchy navigated via `navigate_cause_map` during RCA generation |
| **cdf-source-ref** | Pseudo-URL scheme in RCA markdown linking to CDF instances for in-app preview |
| **Registry** | `DATA_RETRIEVAL_REF_RESOURCE_DEFS` driving parsing, tabs, enrichment, and RCA prompts |

---

## 15. Related Documentation

- Feature specs: `specs/` (spec-kit, behavior reference per feature)
- New project setup: `SETUP-INSTRUCTIONS.md`
- Developer quick start and deploy scripts: `README.md`
- Adding an evidence type: `specs/004-data-retrieval/spec.md` → Registry
