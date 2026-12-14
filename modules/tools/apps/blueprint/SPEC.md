# Blueprint Application — Functional Specification

This specification describes the user-visible behaviour, CDF reads/writes, and runtime configuration of the Blueprint Flows application (`modules/tools/apps/blueprint`).

## 1. Blueprint workspace & canvas

- **Home & navigation**: lists accessible blueprints with "Last edited" timestamps (updated only on actual edits), search, Recently deleted (restore or permanent delete), Duplicate, Rename, Share, and Download actions. Each blueprint has a dedicated URL that survives reload and browser navigation.
- **Canvas editing**: engineers add P&ID or engineering diagram sheets (via the Add documents dialog), draw shapes/lines/text, link shapes or annotations to CDF assets or time series, arrange stacking order, nudge with arrow keys, copy/paste, lock/unlock items or entire sheets, and undo/redo named steps.
- **Sheet copies**: each sheet stores a `BlueprintSheetCopy` reference to the file version it was added with so the sheet remains readable even if the source file changes.
- **Updates tab**: surfaces new, changed, and removed diagram annotations and newer file versions per sheet; Accept applies changes as a single undo step and Decline dismisses them.
- **Pinned cards & Inspector**: asset and time series cards display live values with repaired units, configurable visible fields (Properties, Sections, Rules), and time series ranges (up to 3 years). The Inspector manages linking, unlinking, and sheet attachment.

## 2. Rule evaluation & Rule Library

- **Rule evaluation**: evaluates asset property, time series, and relation rules against live CDF data and colours linked shapes and time series chips by severity (red wins; ties follow rule panel order).
- **Per-user rule switches**: rule group toggle states are stored per user in browser storage so toggling a group does not affect other users.
- **Rule Library**: superusers manage shared global rule groups and bundles (including spreadsheet import); editors import library groups into blueprints and author blueprint-local rule groups.

## 3. Atlas AI, Reports & Comments

- **Atlas sidebar integration**: when `blueprint-agent` (runtime `2.0.0`) is deployed and Atlas is enabled on the project, the open blueprint registers actions with Fusion's Atlas sidebar (`evaluate_rule_group`, `query_rule_group_intersection`, `get_timeseries_values`, `get_blueprint_asset_groups`, `get_comment_threads`, `show_on_blueprint`, `save_as_report`) plus an open-blueprint summary resource. If the agent is absent, AI entry points (Atlas button, Reports, Create rule with AI, comment summaries) stay hidden.
- **Reports**: generates structured reports (optionally including Equipment Risk Summary sections when configured) and saves them to CDF.
- **Comments**: supports comment threads linked to sheets, items, and blueprints (`BlueprintComment` v4 when available, with automatic fallback to v3), retaining context even after a shape or blueprint is deleted.

## 4. Access control & saving

- **Roles**: resolved at login in priority order superuser → editor → viewer (default) using `app.json` `accessControl` group IDs (`blueprint-superusers`, `blueprint-editors`) and per-blueprint `AccessRight` instances. View-only users see a top-bar indicator explaining why editing is disabled.
- **Save safety**: saves retry transient network errors, flag individual unsaveable shapes rather than failing the whole save, refuse to write if an export is missing shapes that were not deleted, and never delete rule groups or bundles that could not be read on open. Unsaved changes prompt on navigation (Stay, Retry, Leave without saving).

## 5. CDF reads, writes & runtime settings

- **DMS space**: `sp_blueprint_datamodel` (`BlueprintAppDataModel` v10). Newer views (`BlueprintComment` v4, `BlueprintSheetCopy` v1, `AppSettings` v3) are probed once per session with graceful fallback to v8/v3/v2 views. Settings saves always write through `AppSettings` v2.
- **Enterprise data**: reads assets, time series, files, and relation views configured in `app.json` `dataModelSettings` (defaults to `cdf_cdm` `CogniteAsset`/`CogniteTimeSeries`/`CogniteFile` `v1`).
- **Runtime configuration (`app.json`)**:
  - `application`: `agentExternalId`, `defaultAgentIds`, `blueprintAgentId`.
  - `accessControl`: `superuserGroupIds`, `editorGroupIds`.
  - `dataModelSettings`: view triplets for Asset, Time Series, and File.
  - `customerConfig`: `vocabularyFile`, `reportTemplateFile`, `reportRiskSections`, `hiddenTimeSeriesPrefixes`, `rulesImportSheetNames`.
  - `projectOverrides`: per-project overrides for app identity and configuration.
