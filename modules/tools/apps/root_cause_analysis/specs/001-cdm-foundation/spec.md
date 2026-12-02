# Feature Specification: CDM Foundation

**Feature Branch**: `001-cdm-foundation`  
**Created**: 2026-07-07  
**Status**: In progress  
**Input**: Application shell for a CDM-only RCA app with generic branding, Fusion auth, investigation workflow navigation, and hardcoded Core Data Model view references.

## User Scenarios & Testing

### User Story 1 — Launch the app in Fusion (Priority: P1)

As a reliability engineer, I want the app to load inside Cognite Fusion with my project context, so that I can investigate assets in my CDF project.

**Why this priority**: Without Fusion connectivity the app cannot access CDF data.

**Independent Test**: Open the deployed app in Fusion and confirm the landing page renders after auth completes.

**Acceptance Scenarios**:

1. **Given** the app is opened in Fusion, **When** host authentication completes, **Then** the landing page is shown with generic product branding.  
2. **Given** Fusion host connection fails, **When** the app loads, **Then** a clear error message is displayed.  
3. **Given** authentication is in progress, **When** the app loads, **Then** a loading indicator is shown.

---

### User Story 2 — Start an investigation workflow (Priority: P1)

As a reliability engineer, I want to start a new RCA investigation from the landing page, so that I enter the correct four-step workflow.

**Why this priority**: Correct entry routing defines the v1 product scope.

**Independent Test**: From landing, choose **New Investigation** and arrive at intake with the workflow bar visible.

**Acceptance Scenarios**:

1. **Given** the landing page, **When** the engineer selects **New Investigation**, **Then** they are taken to the intake step.  
2. **Given** an active investigation flow, **When** the engineer views the header, **Then** a four-step workflow bar shows progress (Equipment → Evidence → Analysis → Report).  
3. **Given** the engineer clicks the app title in the header, **When** on any page, **Then** they return to landing and the workflow resets.
4. **Given** an active investigation flow, **When** the engineer selects **New RCA** in the workflow bar, **Then** a confirmation is required before the current investigation is discarded and the app returns to landing.

---

### User Story 3 — Navigate workflow steps (Priority: P2)

As a reliability engineer, I want to move between workflow steps using the progress bar, so that I can review prior steps during an investigation.

**Why this priority**: Multi-step navigation is core to the investigation UX.

**Independent Test**: Start an investigation, advance through stub pages, and use the workflow bar to jump between completed steps.

**Acceptance Scenarios**:

1. **Given** an active investigation, **When** the engineer clicks a completed step in the workflow bar, **Then** that page opens.  
2. **Given** a future step not yet reached, **When** the engineer views the workflow bar, **Then** that step is not navigable.

### Edge Cases

- Engineer reloads the page mid-flow — v1 does not persist session; returns to landing.  
- Engineer opens app outside Fusion — connection error is shown.  
- Branding logo is configured — header shows the Cognite wordmark beside the app name.

## Requirements

### Functional Requirements

- **FR-001**: The system MUST authenticate via the Fusion host application SDK.  
- **FR-002**: The system MUST read operational data from views configured on the `RCAConfig` node (`inst_rca_app_config` / `rca_config`; shipped default uses Cognite Core Data Model views in `cdf_cdm` and Process Industries views in `cdf_idm`).  
- **FR-003**: The system MUST centralize display branding in a single configuration module editable without component changes.  
- **FR-004**: The system MUST provide a landing page with one active entry path: **New Investigation**.  
- **FR-005**: The system MUST support a four-step investigation workflow: Equipment Overview → Data Retrieval → RCA Analysis → Report Export.  
- **FR-006**: The system MUST expose stub pages for each workflow step so later features can be implemented incrementally.  
- **FR-007**: The system MUST read the two AI agent external IDs (`dataRetrievalExternalId` and `rcaAnalysisExternalId`) from the `RCAConfig` node (`inst_rca_app_config` / `rca_config`).  
- **FR-008**: The system MUST target the CLI deployment configured in `app.json` (placeholder values in source control; runtime org/project/cluster come from the Fusion host and `CogniteClient`).
- **FR-009**: The workflow bar MUST provide a confirmed **New RCA** action that resets the active investigation.

### CDF Data — Views Read (v1 foundation)

| View | Space | Version | Purpose |
|------|-------|---------|---------|
| `RCAConfig` | `dm_sol_rca_app` | `v1` | App runtime configuration node (`inst_rca_app_config` / `rca_config`) |
| `CogniteAsset` | `cdf_cdm` | `v1` | Primary asset selection, hierarchy, and equipment-like children in the shipped Cognite Core mapping |
| `CogniteFile` | `cdf_cdm` | `v1` | Evidence files (later feature) |
| `CogniteFileCategory` | `cdf_cdm` | `v1` | File grouping (later feature) |
| `CogniteTimeSeries` | `cdf_cdm` | `v1` | Trend evidence (later feature) |

Operational view coordinates are configured on `RCAConfig` (`dataModel.views`).

### Key Entities

- **Investigation session**: In-memory navigation state (current page, selected asset, problem description).  
- **Selected asset**: A `CogniteAsset` instance reference (space, externalId, display name).  
- **Branding profile**: Product name, taglines, optional logo paths, agent display name.

## Success Criteria

### Measurable Outcomes

- **SC-001**: Engineers see the landing page within 5 seconds of opening the app in Fusion under normal network conditions.  
- **SC-002**: 100% of investigation starts from landing reach the intake page with workflow bar visible.  
- **SC-003**: Rebranding the app name requires editing only the branding configuration module.  
- **SC-004**: Lint and unit tests pass in CI for the foundation shell.

## Assumptions

- Target CDF project has `CogniteAsset` instances with linked `CogniteFile` and `CogniteTimeSeries` data (or retargeted views on `RCAConfig`).  
- Session persistence across reload is deferred to a later feature.  
- Notification, troubleshooting, work order, and canvas export flows are out of scope for v1.  
- Agent external IDs are configured per deployment on the `RCAConfig` node (`inst_rca_app_config` / `rca_config`) and deployed via `agents/`.
