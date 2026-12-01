# Feature Specification: Equipment Overview

**Feature Branch**: `003-equipment-overview`  
**Created**: 2026-07-07  
**Status**: Done  
**Input**: First workflow step after investigation intake — confirm the primary asset, review properties, and orient with ISO 14224 reliability reference content before evidence gathering.

## User Scenarios & Testing

### User Story 1 — Review the primary asset (Priority: P1)

As a reliability engineer, I want to see properties of the asset I am investigating, so that I confirm I am analyzing the correct equipment.

**Why this priority**: Wrong-asset RCAs are costly; verification happens here.

**Independent Test**: Start an investigation from intake and verify asset properties and selection context on Equipment Overview.

**Acceptance Scenarios**:

1. **Given** a started investigation with a selected asset, **When** Equipment Overview loads, **Then** the asset name, external ID, and problem description are visible.
2. **Given** a started investigation with an optional intake notification, **When** Equipment Overview loads, **Then** the notification title and external ID are visible alongside the asset and problem description.
3. **Given** a resolved asset with scalar properties, **When** the overview renders, **Then** properties appear in a readable label-value layout.
4. **Given** a resolved asset with no displayable scalar properties, **When** the overview renders, **Then** an empty state explains that no properties are available.
5. **Given** complex property values (relations, nested objects), **When** the property list renders, **Then** those fields are omitted from the simple list.

---

### User Story 2 — Orient with ISO 14224 reliability context (Priority: P1)

As a reliability engineer, I want ISO 14224-oriented failure mode and mechanism reference content for my equipment class, so that I frame the RCA with standard reliability taxonomy.

**Why this priority**: RCA investigation uses ISO 14224 taxonomy before formal analysis.

**Independent Test**: Start an investigation for an asset whose name or properties suggest a known class (e.g. pump) and confirm ISO 14224 panels appear.

**Acceptance Scenarios**:

1. **Given** an investigation flow, **When** Equipment Overview loads, **Then** ISO 14224 reference panels are shown (equipment class, failure modes, mode–mechanism matrix, severity and detection annex tables).  
2. **Given** equipment class metadata on the asset (e.g. `classDescription`, `equipClass`) or a matching asset name/description, **When** a bundled reference profile exists, **Then** profile content is tailored to that class.  
3. **Given** no matching reference profile, **When** the overview renders, **Then** panels show graceful fallback copy and shared annex tables where applicable.

---

### User Story 3 — Proceed to evidence gathering (Priority: P1)

As a reliability engineer, I want a clear action to start data retrieval, so that I move to the next workflow step when ready.

**Why this priority**: This step gates the automated evidence phase.

**Independent Test**: Click **Start data retrieval** and land on step 2 with the workflow bar updated.

**Acceptance Scenarios**:

1. **Given** a successfully resolved asset, **When** the engineer chooses **Start data retrieval**, **Then** they navigate to the Data Retrieval step.  
2. **Given** no active investigation flow, **When** Equipment Overview is opened directly, **Then** the engineer is prompted to return to intake.  
3. **Given** asset resolution is in progress, **When** the page is loading, **Then** progress feedback is shown before actions are available.  
4. **Given** asset resolution fails, **When** the error state renders, **Then** retry is offered and data retrieval is not offered until resolved.

### User Story 4 — Change equipment or problem (Priority: P2)

As a reliability engineer, I want to edit the asset or problem description from Equipment Overview without leaving the page, so that I can correct a mistake before gathering evidence.

**Independent Test**: From Equipment Overview, click **Change equipment or problem** and update fields in the modal with current values pre-filled.

**Acceptance Scenarios**:

1. **Given** a started investigation on Equipment Overview, **When** the engineer chooses **Change equipment or problem**, **Then** a modal opens with the current asset and problem description pre-filled.  
2. **Given** saved evidence or RCA for the current session, **When** the engineer chooses **Change equipment or problem**, **Then** a confirmation dialog warns that progress may be discarded before opening the edit modal.

---

### Edge Cases

- Asset not found in CDF — error with retry.  
- Very long property values — truncated with full value in `title` tooltip.  
- Engineer uses workflow bar to return after data retrieval — asset and ISO panels remain consistent for the session.  
- Page reload mid-flow — v1 returns to landing (no session persistence).

## Requirements

### Functional Requirements

- **FR-001**: Equipment Overview MUST be step 1 of the four-step investigation workflow (after intake).  
- **FR-002**: The system MUST fetch full `CogniteAsset` details for the asset selected at intake (`space` + `externalId`).  
- **FR-003**: The system MUST list scalar properties of the resolved asset (excluding hierarchy fields `root`, `path`, `parent`).  
- **FR-004**: The system MUST show ISO 14224 reliability reference panels using bundled static reference data (not CDF queries).  
- **FR-005**: The system MUST resolve ISO profiles from asset properties (`classDescription`, `equipClass`), then description/name, using keyword matching.  
- **FR-006**: The system MUST offer **Start data retrieval** only when the asset is successfully resolved.  
- **FR-007**: The system MUST show loading and error states during asset retrieval.  
- **FR-008**: The system MUST NOT require asset re-selection when intake already provided the asset reference.  
- **FR-009**: The system MUST offer **Change equipment or problem** on Equipment Overview to edit the current asset and problem description in a modal.  
- **FR-010**: When saved evidence or RCA exists for the current session, the system MUST confirm before discarding progress on change.

### CDF Data — Views Read

| View | Space | Version | Purpose |
|------|-------|---------|---------|
| `CogniteAsset` | `cdf_cdm` | `v1` | Full asset properties for overview |

ISO 14224 content is bundled in `src/data/iso14224Reference.ts` — not read from CDF.

### Key Entities

- **Resolved asset**: Primary investigation target with identifier, display name, description, and scalar property bag.  
- **ISO equipment profile**: Bundled failure mode / mechanism reference keyed by equipment class keywords.  
- **Investigation context**: Selected asset reference and problem description from navigation state.

## Success Criteria

- **SC-001**: Engineers can confirm asset identity and reach Data Retrieval in under 2 minutes when not conducting deep taxonomy review.  
- **SC-002**: 100% of investigation sessions show ISO 14224 panels on Equipment Overview.  
- **SC-003**: Asset property section renders within 3 seconds of successful CDF retrieval under normal conditions.  
- **SC-004**: Workflow bar highlights Equipment Overview as step 1 while on this page.

## Assumptions

- Investigation intake has already selected the primary asset (see `specs/002-asset-intake/spec.md`).  
- ISO 14224 reference profiles cover pump, compressor, turbine, heat exchanger, and vessel/separator classes; unrecognised classes show fallback UI.  
- Notification, troubleshooting (ISO 17359), work order, and canvas export flows remain out of v1 scope.
