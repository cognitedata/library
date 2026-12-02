# Feature Specification: RCA Analysis (Agent Draft + Cause Map Walk)

**Feature Branch**: `005-rca-analysis`  
**Created**: 2026-07-07  
**Status**: Done  
**Input**: Produce an AI draft RCA with a live ISO 14224 cause map walk during agent execution.

## User Scenarios & Testing

### User Story 1 — Receive a draft RCA (Priority: P1)

As a reliability engineer, I want an AI-generated draft RCA from my problem statement and evidence, so that I have a first-pass analysis to review before export.

**Independent Test**: Arrive from Data Retrieval, wait for generation, and confirm the draft includes structured sections (executive summary, failure mode, evidence, root cause, recommendations).

**Acceptance Scenarios**:

1. **Given** a primary asset and cached evidence corpus, **When** RCA Analysis loads after **Continue to RCA analysis** (fresh) or workflow-bar revisit with in-session cache, **Then** draft generation starts automatically with visible progress, or a saved draft is shown when the engineer chose **Use cached RCA** on the prior step.  
2. **Given** generation completes, **When** the draft renders, **Then** it appears as markdown in the report pane.  
3. **Given** the engineer returns via the workflow bar, **When** they revisit this step, **Then** the cached draft remains available for the same asset without an on-page cached-vs-fresh prompt.

---

### User Story 2 — Follow the ISO 14224 cause map walk (Priority: P1)

As a reliability engineer, I want to see the ISO 14224 cause map evolve during drafting via `navigate_cause_map` client tool calls, so that I understand the taxonomy path behind the analysis.

**Independent Test**: During loading, observe live cause map levels animate in the sidebar; after completion, inspect the final hierarchy.

**Acceptance Scenarios**:

1. **Given** draft generation in progress, **When** the agent calls `navigate_cause_map`, **Then** cause map levels update live in `CauseMapThinkingPanel`.  
2. **Given** generation completes, **When** the sidebar is open, **Then** the final cause map hierarchy is inspectable from the committed snapshot.  
3. **Given** no cause map data, **When** generation completes, **Then** an explicit empty state is shown.  
4. **Given** a completed RCA for an investigation session, **When** the engineer revisits RCA Analysis from saved session state, the workflow bar, or **Use cached RCA**, **Then** the committed ISO 14224 hierarchy is shown without re-running the agent.

---

### User Story 3 — Proceed to report export (Priority: P1)

As a reliability engineer, I want to advance to report export when the draft is good enough, so that investigation results can be shared.

**Acceptance Scenarios**:

1. **Given** a completed draft, **When** the engineer clicks **Export & share RCA**, **Then** they navigate to report generation.  
2. **Given** generation failed, **When** the engineer views the page, **Then** proceed is unavailable and retry is offered.

---

### User Story 4 — Ask Atlas about the RCA draft (Priority: P2)

As a reliability engineer, I want to open Fusion PAIA to discuss the completed RCA draft, so that I can ask follow-up questions without leaving the investigation workflow.

**Independent Test**: With a completed RCA draft inside Fusion, click **Ask Atlas**, confirm PAIA opens with the configured RCA analysis agent (`agent_rca_analysis` by default) and a short visible seed message while the full report is available via an agent server resource.

**Acceptance Scenarios**:

1. **Given** a completed RCA draft and the app is running inside Fusion, **When** the engineer clicks **Ask Atlas**, **Then** PAIA opens in sidebar mode targeting `config.agents.rcaAnalysisExternalId` (`agent_rca_analysis`), a short visible seed message is injected with `newSession: true`, and the full RCA report is exposed off-screen via the `<resourceServerUri>://rca-draft` agent resource (shipped default: `root-cause-analysis://rca-draft`).  
2. **Given** the engineer has already opened **Ask Atlas** for the current investigation session, **When** they click **Ask Atlas** again, **Then** PAIA reopens without re-seeding (same conversation) while the resource still reflects the latest RCA draft.  
3. **Given** the app is not running inside Fusion (no host API), **When** RCA Analysis renders, **Then** **Ask Atlas** is not shown.  
4. **Given** PAIA open fails, **When** the engineer clicked **Ask Atlas**, **Then** an inline error message is shown.

---

## Requirements

### Functional Requirements

- **FR-001**: RCA Analysis MUST be step 3 of the investigation workflow, after data retrieval.  
- **FR-002**: The system MUST call the `config.agents.rcaAnalysisExternalId` agent (`agent_rca_analysis` by default) programmatically (not PAIA panel).  
- **FR-003**: The agent request MUST register the `navigate_cause_map` client tool and handle tool replies in a multi-turn loop.  
- **FR-004**: The UI MUST animate cause map levels via `causeMapStore` as the agent evaluates siblings at each hierarchy level.  
- **FR-005**: Curated evidence from data retrieval MUST be cached in navigation state and passed into the RCA prompt.  
- **FR-006**: Completed RCA text and committed cause map levels MUST be cached per investigation session for revisit (IndexedDB RCA layer).  
- **FR-007**: The RCA prompt MUST include evidence sections driven by `RCA_REF_RESOURCE_DEFS` (files, time series, notifications, work orders).  
- **FR-008**: The RCA draft MUST include a 5-whys markdown table per root cause hypothesis (Why / Response / Data / Missing Data columns).  
- **FR-009**: `cdf-source-ref` links in the RCA markdown MUST render as clickable badges that open the matching evidence preview when the ref is in the curated cache, or after lazy CDF resolution when the ref is missing from cache.  
- **FR-010**: Asset and equipment citations MUST use `https://cdf-source-ref/asset/<space>/<externalId>` or `https://cdf-source-ref/equipment/<space>/<externalId>`. The URL segment is a logical type; in the shipped Cognite Core mapping both resolve through `CogniteAsset`, while retargeted tenants may use a distinct equipment view.
- **FR-011**: The RCA prompt MUST include a related assets section when `evidence.assets` is non-empty, and MUST instruct the agent to link assets/equipment via cdf-source-ref URLs.

- **FR-012**: When a draft is available and Fusion host API is connected, RCA Analysis MUST offer **Ask Atlas** to open PAIA sidebar with `config.agents.rcaAnalysisExternalId` (`agent_rca_analysis`).  
- **FR-013**: The first **Ask Atlas** per investigation `sessionKey` MUST seed PAIA with a short visible message via `sendAgentMessage` (`newSession: true`); the full RCA report MUST be provided off-screen via an agent server resource (`<resourceServerUri>://rca-draft`, default `root-cause-analysis://rca-draft`). The agent server MUST be registered on demand when **Ask Atlas** is opened (not at app mount).  
- **FR-014**: Subsequent **Ask Atlas** for the same `sessionKey` MUST only reopen the sidebar (no duplicate seed).  
- **FR-015**: Re-running RCA analysis within the same investigation MUST update the agent resource with the latest draft without re-seeding PAIA.
- **FR-016**: When RCA Analysis is restored from saved session state, the UI MUST render the persisted cause map inspection snapshot for that investigation session without re-running the agent.

### Out of Scope (v1)

- Industrial Canvas export (spec 007) — **done in spec 007**  
- Embedded in-app chat panel (PAIA is used instead of `RCAChatPanel`)  
- PAIA agent server actions (resources only in v2)
- Python analysis runtime

## Technical Notes

- Cause map data: `src/assets/merged_cause_maps.json`  
- Client tool handler: `src/services/agent/navigateCauseMap.ts`  
- Agent chat loop: `src/services/agent/agentChat.ts` (`chatWithRcaAgent`)  
- RCA prompt builder: `src/services/rcaAnalysisAgent.ts` (loops `RCA_REF_RESOURCE_DEFS`, related assets section)  
- Source ref links: `src/components/rca/SourceRefLink.tsx` + `src/hooks/useSourceRefResolver.ts` (lazy CDF resolution)  
- UI: `src/pages/RCAAnalysis.tsx` + `src/components/rca/CauseMapThinkingPanel.tsx`

**Ask Atlas (PAIA follow-up):**

- Host connection: `src/hooks/useHostApp.ts`, `src/contexts/HostAppProvider.tsx`
- Agent server (on-demand registration): `src/services/registerRcaAgentServer.ts`, `src/services/rcaAgentResources.ts`
- Off-screen RCA context: `src/services/rcaPaiaResourceState.ts`, `src/services/rcaPaiaContext.ts`
- Per-investigation seed tracking: `src/services/rcaPaiaSession.ts`
- Orchestration: `src/services/openAskAtlasPaia.ts`, `src/hooks/useAskAtlasPaia.ts`

### CDF Data — Agent scope

| View | Space | Version |
|------|-------|---------|
| `CogniteAsset` | `cdf_cdm` | `v1` |
| `CogniteFile` | `cdf_cdm` | `v1` |
| `CogniteTimeSeries` | `cdf_cdm` | `v1` |
| `CogniteNotification` | `cdf_idm` | `v1` |
| `CogniteMaintenanceOrder` | `cdf_idm` | `v1` |
