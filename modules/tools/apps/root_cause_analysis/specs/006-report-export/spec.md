# Feature Specification: Report Export (PDF / Print)

**Feature Branch**: `006-report-export`  
**Created**: 2026-07-07  
**Status**: Done  
**Input**: Final investigation step — preview and download a shareable PDF of the RCA draft with asset and problem context.

## User Scenarios & Testing

### User Story 1 — Preview the investigation report (Priority: P1)

As a reliability engineer, I want to review a formatted report before sharing it, so that I can confirm the RCA draft and investigation context look correct.

**Independent Test**: Complete RCA analysis, navigate to Report Export, and verify header fields and rendered RCA markdown.

**Acceptance Scenarios**:

1. **Given** a cached RCA draft and selected asset, **When** Report Export loads, **Then** the page shows asset identity, problem description, optional intake notification, and the rendered RCA report.  
2. **Given** no RCA draft in session cache, **When** Report Export loads, **Then** the engineer sees guidance to return to RCA Analysis (not an empty silent page).  
3. **Given** the engineer arrived via the workflow bar, **When** they revisit Report Export in the same session, **Then** the cached RCA text is still shown.

---

### User Story 2 — Download PDF via browser print (Priority: P1)

As a reliability engineer, I want to download or print the report as a PDF, so that I can share findings with stakeholders outside Fusion.

**Independent Test**: Click **Download PDF**, confirm the browser print dialog opens and print styles hide chrome while preserving report content.

**Acceptance Scenarios**:

1. **Given** a report preview, **When** the engineer clicks **Download PDF**, **Then** `window.print()` is invoked.  
2. **Given** print preview, **When** rendering, **Then** app navigation, workflow bar, and action bar are hidden; report content flows across pages.  
3. **Given** print output, **When** viewed, **Then** full multi-page text is legible on white background with dark foreground.  

---

### User Story 3 — Complete the four-step workflow (Priority: P1)

As a reliability engineer, I want Report Export to be step 4 of the investigation workflow, so that the flow ends with a shareable artifact.

**Acceptance Scenarios**:

1. **Given** RCA Analysis completed, **When** the engineer clicks **Export & share RCA**, **Then** they land on Report Export.  
2. **Given** Report Export, **When** viewed in the workflow bar, **Then** it is the fourth and final step.

## Requirements

### Functional Requirements

- **FR-001**: Report Export MUST be step 4 of the investigation workflow, after RCA Analysis.  
- **FR-002**: The page MUST read `selectedAsset`, `problemDescription`, and cached RCA text from navigation state (key: `space:externalId`).  
- **FR-003**: The report header MUST include asset name, optional source ID, CDF external ID, problem description, and the intake notification when the starting point includes one.  
- **FR-004**: The report body MUST render the RCA draft as markdown via `MessageResponse` (Streamdown).  
- **FR-005**: **Download PDF** MUST trigger browser print (`window.print()`); no server-side PDF generation in v1.   
- **FR-006**: Print CSS MUST all entire multi-page reports to print.
- **FR-007**: Missing RCA cache MUST show an explicit empty state with navigation back to RCA Analysis.

### Out of Scope (v1)

- Industrial Canvas export (follow-up spec)  
- Evidence summary tables, cause map hierarchy, or work order sections in the PDF  
- Source-reference preview panels  
- Session persistence across browser reload  
- Email or DMS file upload of the PDF

## Technical Notes

- Page: `src/pages/ReportGeneration.tsx`  
- Print styles: `src/styles.css` (`@media print`) — resets `html`, `body`, `#root`, app-shell wrappers, `main`, `.report-export`, `.report-export-scroll`, `.report-export-document`, and markdown table/code containers  
- App shell: `src/App.tsx` — `h-screen` / `overflow-hidden` wrappers carry `print:` overrides (`print:h-auto print:overflow-visible print:block`) so the shell never clips paged output  
- Browser print: `window.print()` directly (works inside Fusion's `<iframe>` — the iframe document prints itself, so no new-window workaround is needed once the CSS no longer clips)  
- RCA cache: `NavigationProvider` → `rcaCache`  
- Layout note: `src/pages/ReportGeneration.tsx` renders a streamlined report document without a separate data-retrieval stats block

## Success Criteria

- **SC-001**: Engineer can reach Report Export from RCA Analysis and print a readable PDF in one action.  
- **SC-002**: Report includes asset + problem header (and intake notification when present) and full RCA markdown body when cache is populated.
