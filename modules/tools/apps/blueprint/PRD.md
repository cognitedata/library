# Blueprint — Product Requirements Document

## Overview

Blueprint is an AI-powered industrial operations intelligence application hosted in Cognite Data Fusion (CDF). It lets process engineers and operations teams turn static engineering diagrams (P&IDs, PDFs) into live, interactive dashboards by layering CDF assets and time series data on top of them, evaluating real-time process values against configurable operating limit rules, and generating AI-written analysis reports.

Without Blueprint, engineers must cross-reference engineering diagrams with live process data manually — switching between drawing tools, CDF dashboards, and spreadsheets to identify exceedances, track work orders, and write reports. Blueprint replaces that fragmented workflow with a single blueprint where diagrams, data, rules, comments, and AI analysis coexist.

---

## Target Users

- **Viewers** — operations and engineering staff who monitor live rule evaluation, alerts, and reports on shared blueprints without authoring
- **Editors** — process engineers who build blueprints, assign assets and time series, author rules, and share them with their team
- **Superusers / administrators** — manage the global rule library, spreadsheet imports, access-control group configuration, and cross-blueprint governance

Users are expected to understand plant operations and CDF data (asset tags, time series, work orders) but need no knowledge of CDF DMS internals or blueprint authoring APIs. See [Roles and Permissions](#roles-and-permissions) for capability details.

---

## Problem Statement

Monitoring industrial plant operations requires correlating live process data with engineering diagrams — a task that today requires:

1. Locating the right P&ID or equipment diagram and keeping it open alongside a separate data tool
2. Knowing which CDF assets and time series correspond to equipment tags on the diagram
3. Manually checking whether current values are within operating limits, corrosion rates, and safety thresholds
4. Tracking work order and maintenance notification status per tag with no visual connection to the diagram
5. Writing periodic analysis reports by hand from scattered data sources

This is repetitive, error-prone, and requires expert knowledge of both the plant and CDF's data model. As asset counts, rule sets, and report cadence grow, the manual approach does not scale. Blueprint automates steps 2–5 above and makes step 1 the starting point for an integrated workflow.

---

## Goals

- Give engineers a single surface where engineering diagrams, live process data, and operating rules coexist
- Automate rule evaluation so exceedances are visible at a glance without manual data lookup
- Enable consistent, reusable rule authoring — including AI-assisted rule creation and spreadsheet import — so domain knowledge is not siloed in individual analysts
- Generate structured AI analysis reports in minutes rather than hours
- Allow teams to share annotated, rule-evaluated blueprints with controlled access

## Non-Goals

- Replacing general-purpose CDF diagramming tools (Blueprint is purpose-built for rule-based risk monitoring, not freeform diagram authoring)
- Authoring or editing P&ID source files
- Direct SCADA or historian integration (data is consumed via CDF time series API, not directly)
- Bulk blueprint generation for many assets simultaneously
- Blueprint approval workflows or formal change management
- Any CDF data model setup — the app assumes CDM assets, time series, files, and work orders already exist in CDF

---

## Roles and Permissions

Blueprint combines **app-level roles** (who can author at all) with **blueprint-level access** (who can open or edit a specific blueprint).

### App-level roles

Resolved at login by matching the user's CDF group membership (name, source ID, or numeric ID) against `accessControl.superuserGroupIds` and `accessControl.editorGroupIds` in `app.json`, overridable in DMS `AppSettings`. Priority: superuser → editor → viewer (default). Group changes take effect on the **next login** (role is not re-resolved mid-session).

| Role | Assignment | Capabilities |
|---|---|---|
| **Viewer** | Default when no configured group matches | Open blueprints with read access; view the blueprint, live rule evaluation, alerts, and reports; use Atlas on the blueprint (in Fusion); add comments on accessible blueprints. Cannot create blueprints or persist blueprint, rule, or sharing changes. |
| **Editor** | Member of an editor group | All viewer capabilities, plus: create blueprints; edit and delete blueprints where granted blueprint-level `WRITE` (own blueprints or explicit grants); author blueprint-local rules (Rule Groups drawer, Create with AI); import global rule groups into a blueprint. Cannot administer the global Rule Library or app access-control settings. |
| **Superuser** | Member of a superuser group | All editor capabilities, plus: implicit `WRITE` on **every** blueprint; see all blueprints on Home (including others' `PROTECTED` blueprints); create, edit, and delete **global** rule groups and bundles; run spreadsheet import; edit superuser/editor group configuration on the Settings page. |

App-level `canEdit` (editor or superuser) is necessary but not sufficient for blueprint edits — see blueprint-level access below.

### Blueprint-level access

Each blueprint has a **visibility** (`PUBLIC`, `PRIVATE`, `PROTECTED`) and optional per-user **access rights** (`READ`, `WRITE`) on the sharing modal.

| Visibility | Home list | Open / read | Notes |
|---|---|---|---|
| `PUBLIC` | Shown to users with access | Any authenticated user gets `READ` unless overridden by an explicit grant | Default discoverable sharing |
| `PRIVATE` | Shown only to owner and granted users | Owner has `WRITE`; others need an explicit `READ` or `WRITE` grant | Not visible to uninvited users |
| `PROTECTED` | Hidden from Home for non-owners | `READ` via direct link for any authenticated user | Unlisted but link-shareable |

**Effective blueprint access** (`getAccessRights`):

1. Superusers → always `WRITE`
2. Blueprint creator → `WRITE`
3. Explicit `accessRights` entry for the user's email → `READ` or `WRITE`
4. `PUBLIC` or `PROTECTED` visibility → `READ`
5. Otherwise → `NONE`

**Effective blueprint edit** requires **both** app-level editor/superuser (`canEdit`) **and** blueprint-level `WRITE`. Viewers with `READ` on a shared blueprint can observe and comment but cannot save shapes, rules, or metadata.

---

## Core Features

### Blueprint Workspace

The central product experience. A full-screen interactive workspace that loads an engineering diagram as a background layer and lets users place and configure shapes on top of it.

**Blueprint authoring**
- Load P&ID diagrams and engineering PDFs as background layers
- Place shapes (rectangles, annotations, free-draw) and text over diagram regions
- Assign each shape to a CDF asset or time series via search
- Add diagram-linked annotation rectangles tied to CDF annotation edges on diagram files
- Search and add time series tags from a sidebar; navigate shapes by document from a navigator sidebar

**Acceptance criteria:**
- Asset and time series shapes link to at most one CDF resource each (`coreAssetExternalId` or `coreTimeseriesExternalId`); file-backed diagram shapes (`FILE_URL`) reference a separate file instance
- Diagram files and annotation-linked resources are resolved via DMS using the Asset, Time Series, and File view triplets from data model settings (`app.json` `dataModelSettings`, optionally overridden in DMS `AppSettings`); diagram annotation positions are loaded from DMS diagram annotation edges
- Blueprint state (shapes, rule assignments, visibility) persists to DMS when a save runs
- Shape edits set a dirty flag on `SAVE_EVENT`; DMS persist runs on a **30-second interval** and on **tab blur / visibility hidden** (not immediately per event). Auto-save is skipped while rule evaluation is in flight or the user lacks app-level `canEdit` or blueprint-level `WRITE`

**Additional UX**
- **Pinned asset and time series cards** — draggable floating overlays on the blueprint showing linked asset or time series metadata, rule outputs, and (for assets) quick actions to add related time series to the blueprint; opened from alerts, the Inspector, or shape actions
- **Populate time series** — modal launched from the Navigator to bulk-discover and place time series shapes from asset-linked regions on the blueprint (skips series already present)
- **Atlas** — chat with the blueprint agent happens in Fusion's own Atlas sidebar, opened from the **Atlas** button in the top bar (shown only inside Fusion, when the `blueprint-agent` is deployed and the user can use agents). The app has no embedded chat panel. While the app is open, Fusion's own Atlas entry also opens on `blueprint-agent`. See [Atlas in Fusion's sidebar](#atlas-in-fusions-sidebar)
- **Linking shapes and text** — from the Inspector, a drawn shape or a text can be linked to an asset or a time series ("Link to asset" / "Link to time series"; the link type can be changed later). A linked shape behaves like an annotation box: magenta for assets, a navy outline for time series, rule groups assigned and colored like annotation boxes, no value shown. Linked text keeps its wording and gets the annotation look on top. Unlinking restores the shape's own style. One **Link panel** (in the Inspector, the selection toolbar and card headers) changes, switches, opens in Search and unlinks the asset or time series, and adds, edits and removes web links, for one shape or several; locked items can't be changed
- **Sheet copies and document versions** — each sheet keeps a saved copy of the file version it was added with, so the sheet stays fully usable if the source file changes or is removed. When a newer version exists the Updates tab offers it; a notice appears when the original file is removed
- **Lock to sheet** — an item attached to a sheet can be locked: it cannot be edited alone but still moves with its sheet. The Inspector's **Attached to** selector shows (and changes) the sheet an item belongs to. Locking a sheet locks everything on it. Deleting a selection that includes locked items asks first
- **Rename and duplicate** — rename from Home, the top bar menu or the title; duplicate opens a dialog for the copy's name and visibility, gives local rule groups and rules their own copies, keeps library groups linked and leaves comments out
- **Recently deleted** — Delete moves a blueprint to **Recently deleted** on Home, where it can be restored or deleted permanently (restore: anyone who could delete it; permanent delete: the owner or a superuser). A link to a deleted blueprint shows a notice instead of the blueprint. Saves never undo a deletion
- **Grouped card fields** — the **Visible fields** menu of asset and time series cards groups fields into Properties, Sections and Rules; every field can be turned off, and the choices are saved per user
- **One icon row** — the selection toolbar and card headers always show Link, Comment, Lock, Customize and More in that order; one that doesn't apply is disabled and its tooltip says why. Customize holds what is shown (Show unit for a time series tag, and the card's fields)
- **Units** — shown from the CDF Units catalog, else the source unit, else the unit saved on the shape; garbled symbols are repaired and placeholders such as "no value" show nothing
- **Unsaved-changes guard** — when navigating away from a blueprint, editors with `WRITE` auto-flush dirty state via save; navigation is blocked while a save is already in flight (user prompted to wait or discard). Changes the database hasn't confirmed are also kept in the browser and merged back after a refresh or crash; if someone else changed the same item meanwhile, the user chooses what to keep

---

### Rule Evaluation

The core intelligence layer. Rules are boolean expressions evaluated by a custom AST-based evaluator against live CDF property values and time series data. When a rule fires, its configured color fill and optional text are applied to the linked shape — turning diagrams into live risk dashboards.

**Rule groups**
- A rule group contains one or more ordered rules, each with: a boolean expression, a color fill, optional text, and optional stroke style
- Rules fire in priority order; the first match wins
- A rule reads only the properties its own bindings name, from the views they name; a binding to a base view (for example `CogniteAsset`) also reads the views that extend it. A rule whose property no such view defines says so under the rule
- **Applies to**: each group's scope is set once in the group editor, per kind: all assets or all time series, or specific items picked by search or from the canvas selection. Asset rules never colour time series chips and time series rules never colour asset boxes. A library group's scope is read-only inside a blueprint
- Property bindings map expression variable names to DMS properties (space/view/version/property), with extractor types: `CURRENT_VALUE` (latest datapoint value for time series shapes), `TIMESTAMP` (latest datapoint timestamp for time series shapes), `METADATA` (nested property via `subExtractor`), `NAME` (instance display name)
- Expressions support `and`/`or`/`not`, comparison operators (`==`, `!=`, `>`, `<`, `>=`, `<=`), and built-in functions (`split`, `Num`, `Str`); `&&`/`||` are normalised to `and`/`or` at parse time
- Relation rules support reverse-direct DMS relations (e.g. count of linked work orders with a given status), producing aggregation context keys with suffixes `_count`, `_any`, `_all`, `_none`, `_min`, `_max` (e.g. `workOrders_count`, `workOrders_any`) available in expressions
- Relation badge overlays render on shapes as Konva badge groups showing linked entity counts; these are ephemeral and not persisted to DMS

**Rule bundles**
- Rule groups are organized into thematic bundles (e.g. "Corrosion", "Safety")
- Bundles support bulk enable/disable that cascades to all member groups. On/off is per user, kept in the browser, and never saved on the blueprint; everything starts off the first time a blueprint is opened

**Rule library**
- Superusers maintain a global rule library of groups and bundles shared across blueprints (create, edit, delete, spreadsheet import)
- Editors can browse the Rule Library and **import** global groups/bundles into their own blueprint via the Rules drawer; they cannot create or delete global library entries
- Blueprint-local rule groups can be authored manually (Rule Groups drawer) or via AI; global rule groups can additionally be bulk-loaded via spreadsheet import where that deployment ships a parser (superuser only)

**AI rule generation**
- Natural-language authoring from the Rule Group Drawer (`Create with AI` modal) or inline in the rule group editor
- The agent calls `get_view_properties` against configured Asset, Time Series, and enterprise relation views, then proposes rule groups with expressions, property bindings, fills, and optional relation parameters (`relationView`, `relationLinkProperty`, `relationFilterCondition`, aggregation suffixes)
- User reviews and edits the draft in the modal before confirming; nothing is written to DMS until the user saves
- Deployment customization: base agent instructions (`agents/blueprint-agent.Agent.yaml`, parameterized via `default.config.yaml`) and `customer/vocabulary.md` (via `app.json` `customerConfig`) shape terminology, routing, and relation-view hints

**Acceptance criteria:**
- Evaluation runs on blueprint load and on rule changes; when time series shapes are present, a 5-minute polling interval re-evaluates automatically. When no time series shapes exist, background polling is disabled
- A failing slot (missing data, expression error) shows a warning in the Inspector rule list and prevents that rule from applying a fill; other shapes and rule groups continue to evaluate
- Relation badge overlays are computed ephemerally from DMS at evaluation time and are not written back to DMS
- Global rule groups are marked `isGlobal: true` in DMS; only superusers can create or delete them in the Rule Library
- AI-proposed rule groups require explicit user confirmation before persisting to DMS

---

### Left Sidebar

A collapsible left sidebar with four tabs: **Data**, **Rules**, **Alerts**, and **Updates**.

- **Data** — `Navigator` when no shape is selected (document tree, add files, populate time series). When a shape is selected, switches to the **Inspector** (linked asset, time series, or file metadata; read-only rule evaluation output).
- **Rules** — `RuleGroupsDrawer` for creating, editing, enabling, assigning, and importing rule groups and bundles (requires blueprint-level `WRITE` and app-level `canEdit`).
- **Alerts** — grouped exceedance summary for time series and asset rule outputs on the current blueprint.
- **Updates** — what changed in CDF since each sheet was added or last updated: diagram annotations that were added, removed, moved or re-linked to another asset, and newer file versions of the sheet. Rows are listed per sheet under **New** and **Declined**. Selecting a row highlights the box on the sheet and offers Before / After; **Accept** applies the change at once as one undo step, **Decline** moves it to Declined, and **Refresh** (or the sheet's "Check this sheet for updates") checks again. Editors see an Updates badge when there is something new.

### Inspector Panel (Data tab)

When a shape is selected on the Data tab, the Inspector shows the linked asset, time series, or file; read-only evaluation output per assigned rule group (which rule fired, fill/text, or evaluation error). Rule groups are created and edited in the **Rules** tab; the Inspector's Rules section only applies a group to the selected shape or takes it out of a group.

**Acceptance criteria:**
- Displays live evaluation output per assigned rule group (read-only)
- Supports assigning a CDF asset or time series to an unlinked shape or text via search (editors with `WRITE` only), changing the link type, and unlinking
- Shows **Attached to** (the sheet the item belongs to) and Lock / Unlock for items attached to a sheet

---

### Commenting

Shape-level and blueprint-level threaded comment panels (`ShapeCommentPanel`), opened from the toolbar or shape context menu. Supports @-mention of user email addresses.

**Acceptance criteria:**
- Comment threads are stored as `BlueprintComment` DMS nodes linked to either a shape or the blueprint root
- Users with any non-`NONE` blueprint access (`READ` or `WRITE`) can add comments; mention autocomplete is built from blueprint `accessRights`, existing comment authors, and the current user; display names come from `profiles.list()`
- Unread comment dots appear on the **Home** page blueprint list (not in the Inspector)
- A "Recent comments" activity feed on the Home page shows threads mentioning the current user or in blueprints they own

---

### Spreadsheet Import (Rule Library)

Optional bulk rule authoring from spreadsheet files (`.xlsx`, `.xls`, or `.csv`), available to superusers on the Rule Library page.

**Deployment note:** The shipped parser (`parseRulesSpreadsheet.ts`) implements **one spreadsheet layout** today (fixed column layout and threshold-row conventions). Which worksheet it opens first is set by `customerConfig.rulesImportSheetNames` (default: the first sheet). It is not a generic spreadsheet importer. For another deployment:

- **Adapt in code** — change the parser and column mapping to match that customer's layout (equipment tags, min/max thresholds, document references, etc.)
- **Read from DMS instead** — with additional work, rules could be sourced from a data model view rather than a file upload
- **Remove entirely** — deployments that do not need bulk import can omit this capability (e.g. do not use Rule Library import, or remove/hide the import entry point in a customer fork)

When enabled, the import fuzzy-matches time series tags to CDF time series instances (via the configured Time Series view from data model settings) and creates global rule groups from matched rows the user confirms.

**Acceptance criteria:**
- Matched, ambiguous, and unmatched rows are surfaced in a confirmation modal
- Users can manually resolve ambiguous or unmatched time series before confirming
- Rule groups are only created for rows the user confirms
- Superuser role required to perform an import

---

### Reports

AI-generated Markdown analysis reports, generated from within a blueprint (`ReportsModal`) and listed on a dedicated **Reports** page.

**Report generation**
- Triggered from a blueprint; the AI uses live rule evaluation results, comment threads, and blueprint context to produce a structured Markdown report
- Default structure (shipped in `customer/report-template.md`) is four sections with **fixed `##` headings** (required for save, compare, and display); per-section content instructions inside each section are customizable:
  1. Blueprint Overview (asset/TS/relation rule group stats)
  2. Risks & Recommendations (grouped by risk theme: Condition, Engineering Basis, Reference, Recommendation)
  3. Action Items
  4. Discussion (comment thread summary)
- Optional **Equipment Risk Summary**: when `customerConfig.reportRiskSections` is set, the report data gets one subsection per entry, listing the assets whose rules in the named rule groups are red/orange or whose fired rule is named as Critical or Warning. Without it, reports have no such section
- Report generation instructions and per-section content guidance are customized per deployment via customer markdown files — primarily `customer/report-template.md` (path set in `app.json` `customerConfig.reportTemplateFile`); agent domain vocabulary for reports and Atlas is supplied separately via `customer/vocabulary.md`

**Report management**
- List all saved reports with columns: Name, Blueprint, Saved By, Saved At
- Filter by name, author, blueprint name, and date range
- View any report as rendered Markdown in a modal
- Compare any two reports side-by-side; when `comparisonMetrics` are present on both saved reports, shows structured deltas (time series rules evaluated, critical exceedance duration, percent time outside critical, unique asset count, unique time series count, action item count, evaluation window hours). **Today, normal save does not populate `comparisonMetrics`** — comparison often falls back to narrative/structural diff only
- Download any report as a PDF (client-side Markdown → PDF via `pdf-lib`)
- Delete reports with confirmation

**Acceptance criteria:**
- Report metadata stored as `BlueprintReport` DMS nodes; report content stored as `text/markdown` in CDF Files
- When structured metrics are present, exceedance duration and percent-outside-critical deltas are color-coded amber (worse) or green (improvement); other metric rows are neutral
- PDF download requires no server-side processing

---

### Access Control (sharing)

Blueprint visibility and per-user grants are configured on the blueprint sharing modal. App-level roles are configured in Settings (superusers only). See [Roles and Permissions](#roles-and-permissions).

**Acceptance criteria:**
- Viewers with `READ` on a blueprint can open, evaluate rules, comment, and use Atlas but cannot save edits
- Editors can create blueprints and edit or delete any blueprint where they have `WRITE` (own blueprints or explicit grants)
- Superusers have `WRITE` on all blueprints and can edit access-control group mappings in Settings
- `PROTECTED` blueprints are readable via direct link but excluded from the Home list for non-owners
- Access control group changes in Settings take effect on next login

---

## AI Integration

### Agent Setup

A single CDF AI Agent is used per project: `blueprint-agent`, deployed on agent runtime **2.0.0** (public preview; set by `blueprint_agent_runtime_version` in `default.config.yaml` and `agentConfig.runtimeVersion` in `app.json`). The agent external ID is configured in `app.json` via `application.blueprintAgentId`, then `agentExternalId`, then `defaultAgentIds[0]` (keep them aligned with `default.config.yaml`); the app reads it at startup and does not auto-create agents. The agent resource is defined statically in `agents/blueprint-agent.Agent.yaml` and deployed via `cdf build` / `cdf deploy`. Until the agent is deployed, every AI entry point (the Atlas button, Reports, Create with AI, comment summaries) stays hidden.

The agent receives a rich structured system prompt ("blueprint context") including: the rule group and bundle catalog, linked asset and time series inventory on the blueprint, current rule evaluation results, and deployment-specific domain vocabulary loaded from `customer/vocabulary.md` (tag naming conventions, equipment naming patterns, DMS identifiers, property naming).

### Atlas in Fusion's sidebar

Chat is not part of the app. Inside Fusion the **Atlas** button opens Fusion's Atlas sidebar on `blueprint-agent` (the app selects it as Atlas's active agent while it is open, so Fusion's own Atlas entry opens on it too), and the open blueprint registers itself with Atlas (`createAgentServer` from `@cognite/app-sdk`) for as long as it is open. The agent can answer questions about rule status, exceedances, equipment risk and comment threads, and can act on the open blueprint. Available to users with blueprint read access.

| Action | Purpose |
|---|---|
| `evaluate_rule_group` | Evaluate a named rule group against live DMS + CDF data; supports topN ranking |
| `query_rule_group_intersection` | Find assets simultaneously matching conditions across multiple rule groups |
| `get_timeseries_values` | Latest values or historical exceedance analysis over a lookback window |
| `get_blueprint_asset_groups` | Identify parallel equipment trains by naming pattern or spatial proximity |
| `get_comment_threads` | Return open comment threads, optionally filtered by asset name |
| `show_on_blueprint` | Select, highlight and navigate to shapes on the open blueprint |
| `save_as_report` | Save the agent's Markdown answer as a blueprint report (the user confirms the title) |

The agent also reads one resource, the **open blueprint summary**: name, sheet count, linked asset and time series counts, rule bundles and groups, the latest rule evaluation summary and the shapes the user has selected.

The in-app AI features that remain (Create with AI, report generation, comment thread summaries) call the agent directly through `AtlasAgentService`.

### "Create with AI" Rule Group Flow

A dedicated modal and inline editor path (`BLUEPRINT_CREATE_RULE_TOOLS`) where the agent discovers available view properties, drafts rule groups with expressions and DMS property bindings (including relation rules), and the user confirms before any group is saved to DMS. Requires app-level `canEdit` and blueprint-level `WRITE`. Instructions combine the deployed agent prompt, runtime blueprint context (shape and rule inventory, existing rule catalog, evaluation results), and `customer/vocabulary.md`.

| Tool | Purpose |
|---|---|
| `get_blueprint_context` | Full rule hierarchy for structural questions |
| `get_view_properties` | List DMS property identifiers for a view (required before new bindings) |
| `create_rule_group` | Propose a new rule group with expressions and property bindings |
| `create_rule_bundle` | Create a bundle, optionally attaching existing groups |
| `assign_rule_group_to_shapes` | Assign a group to all asset shapes, all TS shapes, or all shapes |
| `update_rule` | Patch an existing rule's expression, fill, or text |

**Acceptance criteria:**
- Agent must call `get_view_properties` before introducing bindings not already present in blueprint context
- Relation rules use reverse-direct DMS relations with aggregation context keys (`_count`, `_any`, `_all`, `_none`, `_min`, `_max`)
- Proposed rules are editable in the modal; DMS write occurs only on user save

### Report Generation

The AI generates the analysis report using `get_blueprint_report_data` and `get_comment_threads` (`BLUEPRINT_REPORT_TOOLS` subset). Report structure and section guidance come from `customer/report-template.md` (see Reports above).

---

## Data Model Requirements

The app requires the following to be present in the target CDF project:

| Requirement | Details |
|---|---|
| Blueprint data model | DMS space `sp_blueprint_datamodel` (composed model `BlueprintAppDataModel` **v10**; without its newer views the app works as on v8: no comment link fields, no sheet copies, and the file inspector and asset card field lists come from `app.json`). Key views and current versions: `DigitalBlueprint` v3, `CanvasShape` v3, `CanvasShapeAttribute` v2, `BackgroundFile` v1, `BlueprintRule` v2, `BlueprintRuleBinding` v1, `BlueprintRuleGroup` v1, `BlueprintRuleGroupConfig` v1, `BlueprintRuleBundle` v1, `BlueprintRuleBundleConfig` v1, `BlueprintReport` v3, `BlueprintComment` v4 (v3 stays deployed for older app versions), `BlueprintSheetCopy` v1, `AppSettings` v2 (saves write v2; reads use v3 when it is deployed), `AccessRight` v1, `BlueprintUser` v1, `SmartTag` v1 |
| Assets | Configurable Asset view triplet in data model settings (default `cdf_cdm / CogniteAsset / v1`) |
| Time series | Configurable Time Series view triplet (default `cdf_cdm / CogniteTimeSeries / v1`) |
| Files (P&IDs, diagrams) | Configurable File view triplet (default `cdf_cdm / CogniteFile / v1`); diagram annotation positions via DMS diagram annotation edges, with linked resource types resolved using the Asset, Time Series, and File view triplets from the same settings |
| Time series datapoints | CDF time series API |
| Work orders / notifications | CDF DMS relation views configured in the enterprise data model; accessed via relation rules |
| User profiles | `BlueprintUser` in `sp_blueprint_datamodel` (implements `CDF_User`); shared `CDF_User` in `cdf_apps_shared` for cross-app user nodes |
| AI agent | CDF AI Agents API; agent must be pre-provisioned — external ID from `app.json` `application.blueprintAgentId`, then `agentExternalId`, then `defaultAgentIds[0]`; the deploy scripts generate the agent from `agentExternalId`, so keep them the same |
| Write permission | `sp_blueprint_datamodel` space write access required for blueprint creation, rule authoring, and report saving |

---

## Configuration

### `app.json`

Controls deployment targets (`externalId`, `versionTag`, `infra`, `deployments`: Fusion org, CDF project, cluster base URL, deploy credentials), `application.agentExternalId` / `application.defaultAgentIds`, `agentConfig` (model, query tool, enterprise data model), `dataModelSettings` view triplets, `accessControl` seed group IDs, and `customerConfig`: paths for the vocabulary and report template markdown files plus three optional settings, all off when unset: `reportRiskSections` (report Equipment Risk Summary), `hiddenTimeSeriesPrefixes` (hide duplicate time series copies) and `rulesImportSheetNames` (the spreadsheet import's first sheet). `projectOverrides.<project>` holds values that differ per CDF project, including the app's own `name`, `externalId` and `description`. See README.md.

### Agent instructions and customer markdown

| File | Role |
|---|---|
| `agents/blueprint-agent.Agent.yaml` | Agent definition and instructions, parameterized with `default.config.yaml` variables; customize routing, tool usage and relation-rule patterns per deployment |
| `customer/vocabulary.md` | Domain vocabulary injected into agent context (Atlas, rule generation, reports) — loaded by `loadCustomerConfig.ts` |
| `customer/report-template.md` | Report generation prompt (see Reports) |

### Data model settings

View triplets for Asset, Time Series, and File are defined in `app.json` `dataModelSettings` (defaults in `app-settings.service.ts`), optionally overridden in DMS `AppSettings`. It also stores `superuserGroupIds` and `editorGroupIds`, which the Settings page edits, and, from view v3 (data model v10), `fileInspectorFields` and `assetCardFields`, which the app reads but never writes. Version may be omitted to resolve the latest deployed view at startup.

| Identifier | Default |
|---|---|
| Asset view | `cdf_cdm / CogniteAsset / v1` |
| Time series view | `cdf_cdm / CogniteTimeSeries / v1` |
| File view | `cdf_cdm / CogniteFile / v1` |
| Blueprint data model space | `sp_blueprint_datamodel` |

### `src/Blueprint/agent/customerVocabulary.ts`

Types and render helpers for vocabulary sections injected into the agent system prompt. Parsing and file loading are handled by `loadCustomerConfig.ts` (`import.meta.glob` on `customer/**/*.md`).

---

## Key Constraints and Limitations

| Constraint | Detail |
|---|---|
| Rule expression language | Custom AST evaluator; supports `and`/`or`/`not`, comparison operators, and three built-in functions (`split`, `Num`, `Str`). Unquoted multi-word string literals and `N/A` values require normalisation before evaluation |
| Relation rules | Supported via reverse-direct DMS relations only; arbitrary graph traversal is not supported |
| Badge overlays | Ephemerally computed at evaluation time; never persisted to DMS |
| Blueprint auto-save | 30-second interval plus tab-blur flush; not immediate per shape event; blocked during in-flight rule evaluation |
| Rule evaluation polling | 5-minute interval when time series shapes are present; disabled otherwise. No real-time push from CDF. Latest time series values on chips, cards, the Inspector and rules come from one shared read, refreshed every 30 seconds |
| Spreadsheet import | Optional feature; shipped parser targets one customer's schema (`parseRulesSpreadsheet.ts`). Other layouts require code changes; DMS-sourced rules or removing import for a deployment are supported paths |
| Report storage | Content stored as CDF Files (Markdown); metadata in DMS. No versioning or diff between report edits |
| Report comparison metrics | `comparisonMetrics` field exists on `BlueprintReport` but is not populated by the standard save dialog today — structured comparison is often narrative-only |
| PDF generation | Client-side only via `pdf-lib`; no server-side rendering |
| Access control group changes | Take effect on next login only (app role resolved once at session start) |
| DMS eventual consistency | Blueprint saves and rule group writes may not be immediately visible to concurrent users |
| AI agent is project-scoped | One agent per CDF project; external ID is configured in `app.json`, not auto-created by the app |
| No blueprint validation | App does not verify blueprint structure or rule bindings after creation |

---

## Technology Stack

| Layer | Technology |
|---|---|
| Framework | React 18.3, TypeScript, Vite 7 |
| Diagram rendering | Konva.js 9.x (2D; GPU-cached Konva groups for badge overlays) |
| State — blueprint/global | Recoil (atoms for active blueprint, selected shapes, rule evaluation state) |
| State — server data | TanStack React Query v5 |
| CDF integration | `@cognite/sdk` v10, `@cognite/app-sdk` v0.10 (auth, Fusion hosting, Atlas agent server) |
| UI components | `@cognite/cogs.js` v11 (vendored), Radix UI primitives, Tailwind CSS v4, Tabler icons |
| Rule evaluation | Custom AST-based expression evaluator (`compileRuleExpression` / `ruleExpressionAst`) |
| PDF generation | `pdf-lib` (client-side) |
| Testing | Vitest 4, React Testing Library |
| Linting | Biome |
| Deployment | Cognite Fusion app hosting via `@cognite/cli` |

---

## Success Metrics

- Time to produce a complete, rule-evaluated analysis report reduced from hours (manual) to under 10 minutes
- Engineers can identify active exceedances across all assigned rule groups without leaving the blueprint view
- AI rule group creation produces correct rule expressions and DMS property bindings without manual correction in ≥ 80% of cases (as judged by editors reviewing AI-proposed rule groups before confirming)
- Spreadsheet import (where deployed) successfully matches ≥ 90% of time series tags in the configured schema files without manual intervention
- Blueprints are usable by engineers with no knowledge of CDF DMS internals or the custom rule expression language syntax
