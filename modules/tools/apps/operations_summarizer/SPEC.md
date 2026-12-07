# Feature Specification: Operations Summarizer

**App**: Operations Summarizer (`operations-summarizer`)  
**Status**: Current product  
**Related**: [PRD.md](./PRD.md) (goals, non-goals), [README.md](./README.md#deployment) (deploy and CDF prerequisites)

This file is the source of truth for **user-visible behavior**. Update it when workflow, CDF reads/writes, or AI agent behavior changes.

---

## Overview

The Operations Summarizer is an AI-assisted Cognite Fusion (Flows) app that turns CDF operational metadata into a plain-language summary for a chosen date range. The user picks data types, generates a summary, saves it, and can later re-run the same period against a saved baseline to score consistency.

Without the app, analysts write queries or read raw tables to see what changed across assets, files, work orders, time series, and equipment. The app replaces that with a two-page flow: Summaries and Tests.

The app summarizes **metadata** (names, descriptions, relationships). It does not summarize time-series values or provide live monitoring.

---

## Personas

- **Operations analyst** — generates summaries and reviews history.
- **Operations manager** — reviews test scores and trends.
- **Platform admin** — deploys the module and edits prompts on the config node.

Users know operational data types and date ranges. They do not need to write CDF queries or call the Agents API.

---

## Out of scope

- Real-time dashboards or sensor-value analysis.
- Multi-project or multi-tenant selection inside one session.
- Scheduled or bulk summary generation from the UI.
- Authoring CDM views (`CogniteAsset`, `CogniteFile`, `CogniteActivity`, `CogniteTimeSeries`, `CogniteEquipment`).

---

## User scenarios and testing

### User Story 1 — Generate a summary (Priority: P1)

As an analyst, I want to pick a date range and data types and generate a summary, so I can read what changed without writing queries.

**Independent test**: Open Summaries, expand Create, set dates and types, Generate. A progress bar advances and a result panel shows formatted text with Download Markdown (the function auto-saves the summary to CDF).

**Acceptance scenarios**:

1. **Given** Summaries, **When** I open Create, **Then** I can set a start and end date and toggle Assets, Files, Work Orders, Time Series, and Equipment.
2. **Given** a valid range and at least one type, **When** I generate, **Then** the app calls `Operations_Summarizer_Function_v2`, which reads matching instances and returns one summary.
3. **Given** Work Orders, **When** they are fetched, **Then** they are grouped into Completed, Ongoing, and Scheduled before summarization.
4. **Given** more instances than the per-type cap, **When** generation finishes, **Then** the summary is truncated and I see a truncation warning.
5. **Given** a finished run, **Then** the function saves the summary as a `CogniteFile` in the `ops_summaries` space, and the result panel shows the space and external ID.
6. **Given** any data type fails during a run, **When** the error dialog appears, **Then** nothing is saved, the dialog lists the failed data types, and I can retry (up to three times) or reset. If the function returned partial markdown despite failing, the dialog also offers a "Download markdown" action alongside Retry.

### User Story 2 — Manage saved summaries (Priority: P1)

As an analyst, I want a history of saved summaries I can filter, open, download, delete, or send to testing.

**Independent test**: With saved summaries in CDF, filter the table, open one, download Markdown or PDF, and delete one after confirmation.

**Acceptance scenarios**:

1. **Given** saved summaries, **When** the table loads, **Then** rows are cursor-paginated from CDF ordered by `uploadedTime` descending (most recently uploaded first).
2. **Given** filters, **When** I set a date range, **Then** rows whose summary period overlaps the range (both end days included) are shown; **When** I toggle data types, **Then** rows are also filtered by type. Both filters are applied client-side while paging through CDF up to a 1 000-record scan cap; when the cap is reached with more pages remaining, an info banner advises narrowing the filters. Clear resets both.
3. **Given** a row, **When** I view it, **Then** a detail modal shows the summary as Markdown, including a podcast tab when a podcast exists or can be generated. If podcast generation partially fails (e.g. audio fails after script generation), the error is shown while any returned script is still displayed and the podcast cache is refreshed.
4. **Given** a row, **When** I choose Test, **Then** the Tests page opens with that summary as the baseline.
5. **Given** a row, **When** I delete and confirm, **Then** the instance is removed from CDF.
6. **Given** the list, **When** I refresh, **Then** the table reloads and shows success feedback, or an error dialog with Retry on failure.

### User Story 3 — Score a summary against a baseline (Priority: P1)

As a manager, I want to re-run a saved summary and see Similarity and Data Accuracy scores plus comparison analysis, so I can tell whether the AI stayed consistent.

**Independent test**: On Tests, pick a baseline, run the test, and see two 0–100 scores (Similarity and Data Accuracy) plus comparison analysis text. Save the report or export YAML.

**Acceptance scenarios**:

1. **Given** saved summaries, **When** I open Create test, **Then** I can pick a recent baseline (optionally filtered by summary created date) and override its date range and data types.
2. **Given** a baseline, **When** I run the test, **Then** the app regenerates a summary with the same pipeline, compares it to the baseline, and shows two 0–100 scores (Similarity and Data Accuracy; no third dimension) plus comparison analysis text.
3. **Given** scores, **When** they render, **Then** tiers are Excellent (90+), Good (70–89), and Needs attention (below 70).
4. **Given** a finished test, **When** I save, **Then** the report is stored in `ops_summaries` and references the baseline via `baselineExternalId` and `baselineSpace`. If updating the aggregate stats rollup fails after saving, a non-blocking warning banner with Retry is shown. YAML export and copy stay client-side.
5. **Given** saved reports, **When** I am not creating a test, **Then** the history list, cards, and aggregate stats bar are Similarity-only (showing total count, average Similarity score, and counts per tier), rows are cursor-paginated from CDF ordered by `uploadedTime` descending, and I can filter the current page by score range. Data Accuracy appears in live results and in the report detail modal ("n/a" when absent).
6. **Given** a report row, **When** I view, download Markdown, or delete, **Then** those actions match the summaries table pattern (confirm before delete).

### User Story 4 — Run inside Fusion (Priority: P1)

As a user, I want the app to authenticate through Fusion and use the current CDF project.

**Independent test**: Open the app in Fusion; after auth, Summaries renders. Open outside Fusion; the connection or auth error is clear.

---

## Edge cases

- No instances in range — generation completes with an empty or minimal summary for that type; the result is still shown.
- Dataset larger than the per-type cap — generation stops at the cap and shows a truncation warning.
- Work order status missing — the instance still appears; bucketing uses the status fields the pipeline already reads.
- Agent missing — the app creates the agent from the config node when the user has `agents:write`. Otherwise the Summaries page shows a banner naming the missing agent ID and Generate stays disabled.
- Podcast function not deployed — the podcast tab shows that no podcast exists and generation fails with a visible error; viewing the summary text still works.
- Reload mid-generation — in-progress generation is not restored; saved summaries remain in CDF.

---

## Functional requirements

- **FR-001**: Authenticate through the Fusion / `@cognite/app-sdk` host; do not require the user to paste CDF tokens in the UI.
- **FR-002**: Provide Summaries and Tests, with light and dark theme.
- **FR-003**: Generate a summary for a date range across the selected CDM data types by calling `Operations_Summarizer_Function_v2`.
- **FR-004**: The function caps instances per data type and the app shows a truncation warning when the cap is hit.
- **FR-005**: Save summaries and test reports as `CogniteFile` instances in `ops_summaries`.
- **FR-006**: List, filter, view, download (Markdown and PDF for summaries), and delete saved summaries; offer Test to seed the Tests page.
- **FR-007**: Re-run a baseline and persist two 0–100 scores (Similarity and Data Accuracy) plus comparison analysis text.
- **FR-008**: Show score tiers and aggregate test stats.
- **FR-009**: The agent is identified only by the config node's `agent.externalId` (Toolkit variable `ops_agent_external_id`); there is no lookup by name and no fallback. Prompts change only by editing the config node. The app creates the agent when it is missing and the user has `agents:write`; otherwise a banner explains why Generate is disabled.
- **FR-010**: Surface loading and error states for generation, save, list, download, delete, test run, and permission checks, with retry (a full rerun of the action) where a rerun is safe. A failed Tests refresh shows its error in a dialog with Retry.
- **FR-011**: From a saved summary, generate or play a podcast (audio plus transcript) by calling `Operations_Summarizer_Function_v2`.

---

## CDF data

### Views read

| View | Space | Version | Purpose |
|------|-------|---------|---------|
| `CogniteAsset` | `cdf_cdm` | `v1` | Asset metadata in range |
| `CogniteFile` | `cdf_cdm` | `v1` | File metadata in range; also the shape of saved summaries |
| `CogniteActivity` | `cdf_cdm` | `v1` | Work orders, bucketed by status |
| `CogniteTimeSeries` | `cdf_cdm` | `v1` | Time series metadata (not values) |
| `CogniteEquipment` | `cdf_cdm` | `v1` | Equipment metadata in range |

View identifiers come from the config node via `src/config/viewIds.ts` (`VIEW_IDS`, re-exported by `src/types/operations.ts`). Change them on the config node only when the tenant’s views differ.

### Spaces written

| Space | Purpose |
|-------|---------|
| `ops_summaries` | Saved summaries and test reports as `CogniteFile` nodes, plus uploaded file content |

### AI and functions

| Item | Convention |
|------|------------|
| Agent external ID | `agent.externalId` on the config node (`ops_agent_external_id`, default `operation_summarizer_helper_agent`) |
| Calls | The app calls `Operations_Summarizer_Function_v2` for summaries and podcasts. The Tests page calls `POST /ai/chat/completions` to compare two summaries. |
| Default model | `agent.defaultLanguageModel` on the config node (used only when the app creates a missing default agent) |
---

## Constraints

| Constraint | Detail |
|------------|--------|
| Metadata only | Time-series values are not read |
| Instance page size | Up to 1 000 instances per Data Modeling request |
| Chunk size | 50 instances per AI call |
| Per-type cap | 5 000 instances (config-driven via `ops_limits_max_instances_per_datatype`); excess is dropped and warned |
| One project per session | Project comes from the Fusion host |
| Agent writes | Creating a missing agent requires `agents:write` |
| Summary writes | Require Data Modeling write on `ops_summaries` and Files write |

---

## Success criteria

- An analyst can generate a summary for a typical date range in a few clicks and read it without the CDF query console.
- A saved summary can be re-run as a test and yields two 0–100 scores (Similarity and Data Accuracy) plus comparison analysis text and a stored report.
- An admin can change prompts by editing the config node, without a frontend deploy.
- A user without `agents:write` can still generate and review summaries once the agent exists.
