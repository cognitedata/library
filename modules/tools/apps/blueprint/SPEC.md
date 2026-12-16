# Blueprint — Feature Specification

## Overview

Blueprint is a Cognite Data Fusion (CDF) Flows custom application (`modules/tools/apps/blueprint`) for building, annotating, and monitoring interactive engineering blueprints (P&IDs and diagrams) linked to live CDF assets, time series, files, and rules. Runtime configuration lives on a Toolkit-deployed `blueprint_config` DMS node (`inst_blueprint_app_config`); `app.json` is used only by the Cognite CLI at deploy time and is never imported by the running app.

## Personas

- **Viewer (default)**: opens shared blueprints, inspects pinned asset/time series cards, toggles personal rule switches, and reads comments and reports. Sees a top-bar indicator explaining why editing is disabled.
- **Editor** (`blueprint-editors` group or per-blueprint `WRITE` `AccessRight`): creates and edits blueprints, adds diagram sheets, draws shapes and links CDF resources, authors blueprint-local rule groups, imports global library rule groups, writes comments, and generates reports.
- **Superuser** (`blueprint-superusers` group): all Editor capabilities plus managing the shared global Rule Library (global rule groups, bundles, and spreadsheet import) and viewing read-only Settings.

## Out of scope

- Mutating runtime configuration from the Settings UI (Settings is read-only; configuration changes are deployed via Cognite Toolkit on `blueprint_config`).
- Generic arbitrary-layout spreadsheet import (the shipped parser supports one fixed column/threshold-row layout).
- Modifying deployed view versions in place (`BlueprintComment.View.yaml` stays `v3` and `AppSettings.View.yaml` stays `v2`).

## User scenarios and testing

### P1 — Blueprint workspace & canvas
- Home lists accessible blueprints with "Last edited" timestamps (updated only on actual edits), search, Recently deleted (restore or permanent delete), Duplicate, Rename, Share, and Download actions.
- Each blueprint has a dedicated URL that survives reload and browser navigation.
- Engineers add P&ID or engineering diagram sheets (via Add documents), draw shapes/lines/text, link shapes or annotations to CDF assets or time series, arrange stacking order, nudge with arrow keys, copy/paste, lock/unlock items or sheets, and undo/redo named steps.
- Each sheet stores a `BlueprintSheetCopy` reference to the file version it was added with so the sheet remains readable even if the source file changes.
- The Updates tab surfaces new, changed, and removed diagram annotations and newer file versions per sheet; Accept applies changes as a single undo step and Decline dismisses them.
- Pinned asset and time series cards display live values with repaired units, configurable visible fields (Properties, Sections, Rules), and time series ranges (up to 3 years).

### P2 — Rule evaluation & Rule Library
- Evaluates asset property, time series, and relation rules against live CDF data and colours linked shapes and time series chips by severity (red wins; ties follow rule panel order).
- Rule group toggle states are stored per user in browser storage so toggling a group does not affect other users.
- Superusers manage shared global rule groups and bundles (including spreadsheet import); editors import library groups into blueprints and author blueprint-local rule groups.

### P3 — Atlas AI, Reports & Comments
- When `blueprint-agent` (runtime `2.0.0`) is deployed and Atlas is enabled on the project, the open blueprint registers actions with Fusion's Atlas sidebar (`evaluate_rule_group`, `query_rule_group_intersection`, `get_timeseries_values`, `get_blueprint_asset_groups`, `get_comment_threads`, `show_on_blueprint`, `save_as_report`) plus an open-blueprint summary resource.
- Reports generate structured analysis reports (optionally including Equipment Risk Summary sections when configured on `blueprint_config`) and save them to CDF.
- Comments support threads linked to sheets, items, and blueprints (`BlueprintComment` v4 when available, with automatic fallback to v3), retaining context even after a shape or blueprint is deleted.

## Edge cases

- **Missing Toolkit config node**: if `blueprint_config` is not deployed in `inst_blueprint_app_config`, the app renders a setup screen instead of crashing.
- **Missing Atlas agent**: if `blueprint-agent` is absent or Atlas is disabled, AI entry points (Atlas button, Reports, Create rule with AI, comment summaries) stay hidden.
- **Older data model deployments**: newer views (`BlueprintComment` v4, `BlueprintSheetCopy` v1, `AppSettings` v3) are probed once per session; when absent, the app falls back to v8/v3/v2 views without failing.
- **Save safety**: saves retry transient network errors, flag individual unsaveable shapes rather than failing the whole save, refuse to write if an export is missing shapes that were not deleted, and never delete rule groups or bundles that could not be read on open. Unsaved changes prompt on navigation (Stay, Retry, Leave without saving).
- **Fusion links without referrer org**: Fusion links resolve organization and cluster from the embedding Fusion host/referrer and project from the runtime CDF client; when the referrer has no organization, links fall back to `fusion.fallbackOrganization` on the `blueprint_config` node (or plain `fusion.cognite.com` when empty).

## Functional requirements

- **Role resolution**: resolved at login in priority order superuser -> editor -> viewer (default) using `accessControl` group IDs on `blueprint_config` and per-blueprint `AccessRight` instances.
- **Runtime configuration**: loaded from the `blueprint_config` DMS node (`dm_sol_blueprint_app` / `BlueprintConfig_SOL` / `inst_blueprint_app_config`):
  - `app`: `name`, `externalId`, `description`.
  - `agent`: `externalId`, `defaultAgentIds`, `vocabulary` (domain vocabulary for Atlas, rule generation, and reports).
  - `accessControl`: `superuserGroupIds`, `editorGroupIds`.
  - `dataModel`: view triplets for Asset, Time Series, and File (`views`).
  - `fusion`: `hostSuffix`, `fallbackOrganization`, `defaultBaseUrl`.
  - `reports`: `template`, `riskSections`.
  - `rules`: `hiddenTimeSeriesPrefixes`, `importSheetNames`.
- **Fusion deep links**: generated from the Fusion host/referrer, runtime CDF project, and `fusion.fallbackOrganization` — never from `app.json` deployments.

## CDF data

### Views read
- Own schema (`sp_blueprint_datamodel`, `BlueprintAppDataModel` v10): `DigitalBlueprint`, `BackgroundFile`, `BlueprintSheetCopy` (v1), `CanvasShape`, `CanvasShapeAttribute`, `SmartTag`, `BlueprintRule`, `BlueprintRuleGroup`, `BlueprintRuleGroupConfig`, `BlueprintRuleBundle`, `BlueprintRuleBundleConfig`, `BlueprintRuleSet`, `BlueprintRuleBinding`, `BlueprintRuleOutput`, `BlueprintReport`, `BlueprintComment` (v4 with v3 fallback), `BlueprintUser`, `AccessRight`, `AppSettings` (v3 with v2 fallback).
- Config schema (`dm_sol_blueprint_app`, `BlueprintConfig_SOL`): `BlueprintConfig` (`blueprint_config` node in `inst_blueprint_app_config`).
- Enterprise data: Asset, Time Series, File, and relation views configured on `blueprint_config` (defaults to `cdf_cdm` `CogniteAsset` / `CogniteTimeSeries` / `CogniteFile` `v1`).

### Spaces written
- `sp_blueprint_datamodel`: blueprint instances, shapes, rules, reports, comments, and `AppSettings` (v2).

### AI
- `blueprint-agent` (Atlas AI agent, runtime `2.0.0`) registered via `agents/blueprint-agent.Agent.yaml`.

## Constraints

- `app.json` is CLI-only and must not be imported by any non-test source file under `src/`.
- `BlueprintComment.View.yaml` must stay `v3` and `AppSettings.View.yaml` must stay `v2` (guarded by `src/config/toolkit-drift.test.ts`).
- `package-lock.json` must resolve packages only from `https://registry.npmjs.org/` or `file:vendor/` (guarded by `src/config/lockfile.test.ts`).

## Success criteria

- Engineers can open, edit, evaluate rules on, comment on, and generate reports for P&ID blueprints with live CDF data and zero data loss on transient network failures.
- All runtime customization (views, access groups, agent ID, vocabulary, report template, Fusion fallback org) is controlled declaratively through Cognite Toolkit (`blueprint_config`) with no per-project `app.json` edits required.
