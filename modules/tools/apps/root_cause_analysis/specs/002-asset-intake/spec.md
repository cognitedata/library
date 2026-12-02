# Feature Specification: Asset Intake (Unified Search)

**Feature Branch**: `002-asset-intake`  
**Created**: 2026-07-07  
**Status**: Done  
**Input**: Investigation intake with a single unified search box querying CogniteAsset and CogniteNotification in CDF, plus problem description.

## User Scenarios & Testing

### User Story 1 — Find an asset or notification with one search field (Priority: P1)

As a reliability engineer, I want one search box to find assets or maintenance notifications by ID or name, so that I do not need to know which object type I am starting from.

**Why this priority**: Unified search is the primary intake interaction.

**Independent Test**: Type at least two characters, see matching assets and/or notifications, select one, and confirm the selection chips reflect the choice.

**Acceptance Scenarios**:

1. **Given** the intake page, **When** the engineer types fewer than two characters, **Then** no CDF search is performed.  
2. **Given** a query of two or more characters, **When** the debounced search runs (typing, paste, or browser autocomplete), **Then** assets use full text search (AND first, OR fallback) and notifications use prefix search on `externalId` and `name`.  
3. **Given** exactly one unified result, **When** the search settles, **Then** that result is auto-selected.  
4. **Given** search results, **When** the engineer selects an asset, **Then** the asset chip is shown.  
5. **Given** search results, **When** the engineer selects a notification, **Then** notification and resolved asset chips are shown (when linked), and the problem description is prefilled from title, description, and due date (editable; status is not included).

---

### User Story 2 — Start investigation (Priority: P1)

As a reliability engineer, I want to describe the problem and start the workflow, so that downstream steps have context.

**Acceptance Scenarios**:

1. **Given** a resolved asset and non-empty problem description, **When** the engineer starts the investigation, **Then** the four-step workflow begins on Equipment Overview with `StartingPointData` (asset, problem description, optional notification) carried through navigation, session persistence, and RCA analysis.  
2. **Given** a notification without a linked asset, **When** the engineer has not selected an asset, **Then** the start action is disabled and a manual asset search is shown.  
3. **Given** missing asset or empty problem description, **When** the engineer views the start action, **Then** it is disabled.

## Requirements

### Functional Requirements

- **FR-001**: Discovery MUST use a single unified search input (not separate name/external ID fields).  
- **FR-002**: Asset search MUST query configured intake views (currently `cdf_cdm.CogniteAsset`) via CDF instances search and list APIs.  
- **FR-003**: Notification search MUST query `cdf_idm.CogniteNotification` by `externalId` and `name` prefix while typing.  
- **FR-004**: Search MUST debounce input (300ms) and require minimum two characters.  
- **FR-005**: Debounced search (300ms) MUST run full asset text search (AND then OR) for every settled input value, including browser autocomplete fills; notifications remain prefix-only.  
- **FR-006**: Results MUST distinguish notifications and assets in the dropdown.  
- **FR-007**: Selecting a notification MUST prefill the problem description (title, description, due date — not status) and resolve the linked asset when present.  
- **FR-008**: Investigation state MUST use extensible `StartingPointData` so future starting kinds (e.g. impact incidents) can be added without new ad-hoc navigation fields.

### Implementation notes (intake selection chips)

Intake chips are **config-driven**, not per-type React components:

| Layer | Location |
|-------|----------|
| View config (`dataModel.views`, `viewMappings`) + UI formatters | `data_modeling/rca_config.Node.yaml` + `src/services/cdfViews.ts` (`getIntakeSelectionKinds`, `getIntakeSelectionConfig`) |
| DTO → property bag + `buildIntakeSelectionDisplay` | `src/services/intakeSelection.ts` |
| Badge colors/icons | `src/services/sourceRefBadgeStyles.ts` |
| UI (chip = badge + optional clear) | `src/components/incident/SelectionDetailBadge.tsx` |

To add a starting-point type, follow [README → Adding an intake starting-point type](../../README.md#adding-an-intake-starting-point-type). `incident` is an optional view on `RCAConfig` (omitted in the shipped node) with UI metadata ready in `VIEW_UI.incident` for future impact-incident search.

### CDF Data — Views Read

| View | Space | Version | Use |
|------|-------|---------|-----|
| `CogniteAsset` | `cdf_cdm` | `v1` | Asset intake search |
| `CogniteNotification` | `cdf_idm` | `v1` | Notification intake search; `asset` relation for linked asset resolution |

## Assumptions

- No site filter in v1.  
- No impact-incident search in v1; `StartingPointData` is designed to add it later.  
- Additional asset-like views (FunctionalLocation, Equipment, EquipmentTag) can be enabled by extending search-configured views without changing intake UI structure.
