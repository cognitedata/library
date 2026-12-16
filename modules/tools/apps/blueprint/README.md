# Blueprint Application

## Overview

Blueprint is a Cognite Fusion custom application that turns P&IDs and engineering diagrams into live interactive workspaces with rule-based status colouring, time series overlays, comments, reports, and an Atlas AI agent (`blueprint-agent`).

### Key capabilities

- **Live blueprint canvas**: lay out P&ID and engineering diagram sheets, link shapes and annotations to CDF assets and time series, pan/zoom, undo/redo, arrange, lock, and review diagram annotation or file-version updates in the **Updates** tab.
- **Rule evaluation & Rule Library**: evaluate asset, time series, and relation rules against live CDF data, colour shapes by severity, and manage blueprint-local or shared library rule groups and bundles.
- **Reports & comments**: generate structured risk/status reports and collaborate via sheet- and item-linked comment threads.
- **Atlas AI integration**: connects to `blueprint-agent` (runtime `2.0.0`) in Fusion's Atlas sidebar with open-blueprint actions (`evaluate_rule_group`, `query_rule_group_intersection`, `get_timeseries_values`, `get_blueprint_asset_groups`, `get_comment_threads`, `show_on_blueprint`, `save_as_report`).

### Roles

| CDF Group / Role | Blueprint Role | Typical Use |
|------------------|----------------|-------------|
| *(no matching group)* | Viewer | Monitor shared blueprints, rule evaluation, reports, and Atlas; cannot create or persist edits |
| `{{ blueprint_editors_group }}` (`blueprint-editors`) | Editor | Create and edit blueprints (with blueprint-level `WRITE`), shapes, blueprint-local rules, comments, and reports; import from the global rule library |
| `{{ blueprint_superusers_group }}` (`blueprint-superusers`) | Superuser | Everything editors can do, plus implicit `WRITE` on all blueprints, global rule library administration, spreadsheet import, and Settings access-control configuration |

Role priority at login is superuser → editor → viewer (default).

---

## Module Components

This module (`dp:blueprint:blueprint`, pack `dp:blueprint`) bundles the CDF Toolkit resources and the Flows React/TypeScript application:

| Resource | Path | Description |
|----------|------|-------------|
| Data model & space | `data_modeling/` | Space `sp_blueprint_datamodel`, `BlueprintAppDataModel` v10, containers, views, and edge types |
| Access groups | `auth/blueprint.Group.yaml` | `blueprint-editors` and `blueprint-superusers` CDF groups with DMS, asset, time series, and file capabilities |
| AI agent | `agents/blueprint-agent.Agent.yaml` | `blueprint-agent` (runtime `2.0.0`) with instructions, Query tool, and Query Time Series Datapoints tool |
| Default config | `default.config.yaml` | Toolkit variables for space, agent id/model/runtime, group names, enterprise data model, and Entra source IDs |
| Flows web app | `src/`, `app.json`, `package.json` | React + Vite + TypeScript Flows application |

### Fixed identifiers

Do not rename the following identifiers without a coordinated app and data-migration update:

- **Space**: `sp_blueprint_datamodel` (hard-coded in `src/utils/cdf/blueprint-views.ts`).
- **View versions**: `BlueprintComment.View.yaml` must stay at `v3` and `AppSettings.View.yaml` must stay at `v2` (new fields go in `BlueprintComment.v4.View.yaml` and `AppSettings.v3.View.yaml`). Guarded by `src/config/toolkit-drift.test.ts`.
- **Drift guard**: `src/config/toolkit-drift.test.ts` keeps `app.json` (`accessControl`, `application.agentExternalId`) aligned with `default.config.yaml`, `auth/blueprint.Group.yaml`, `agents/blueprint-agent.Agent.yaml`, and `data_modeling/sp_blueprint_datamodel.space.yaml`.

---

## Deployment

### Prerequisites

- **Cognite Toolkit (`cdf`)** with `agents = true` enabled under `[alpha_flags]` in your project's `cdf.toml`.
- **Node.js** `>=22.13.0` (matching `package.json` `engines`) and **npm** `>=11.10.0`.
- Entra ID group object IDs if linking `blueprint-editors` / `blueprint-superusers` via `sourceId`.

### 1. Add and deploy Toolkit resources

From your Cognite Toolkit project root:

```bash
cdf modules add
# Select the "Blueprint" (dp:blueprint) pack
```

Review and set the variables in your `config.<env>.yaml` (merged from `default.config.yaml`), including `blueprint_editors_source_id`, `blueprint_superusers_source_id`, and your enterprise data model (`blueprint_enterprise_dm_space`, `blueprint_enterprise_dm_external_id`, `blueprint_enterprise_dm_version`).

Build and deploy the data model, access groups, and AI agent:

```bash
cdf build --env=<env>
cdf deploy --env=<env>
```

### 2. Configure and deploy the Flows app

From `modules/tools/apps/blueprint/`:

1. Update `app.json` `deployments[]` placeholders (`ORG`, `PROJECT`, `BASE_URL`, `CLIENT_ID`, `SECRET_NAME`) for your target CDF project.
2. Install dependencies and deploy the app directly with the Cognite CLI:
   - `npm ci` (or `npm ci --ignore-scripts` on Windows PowerShell 5.1)
   - `npm run deploy` (`npx @cognite/cli@latest apps deploy --interactive`)
   - `npm start` for local development in Fusion
3. Sign, publish, and activate when promoting a release:
   - `npx @cognite/cli@latest apps sign`
   - `npx @cognite/cli@latest apps publish .`
   - `npm run activate` (`npx @cognite/cli@latest apps activate --interactive`)
   - `npx @cognite/cli@latest apps status .`
3. Install dependencies and deploy:

```bash
npm ci
npm run deploy -- --project <your-cdf-project>
```

4. Sign, publish, and activate the uploaded draft in Cognite Fusion (Apps administration).

### Verification checklist

- `sp_blueprint_datamodel` and `BlueprintAppDataModel` v10 exist in CDF Data Modeling.
- `dm_sol_blueprint_app` (`BlueprintConfig_SOL` / `BlueprintConfig`) and `inst_blueprint_app_config` (`blueprint_config`) exist in CDF Data Modeling.
- `blueprint-editors` and `blueprint-superusers` groups exist in CDF IAM and grant `dataModels:read` on `dm_sol_blueprint_app`, `dataModelInstances:read` on `inst_blueprint_app_config`, and read/write on `sp_blueprint_datamodel` instances.
- `blueprint-agent` exists in CDF Agents; opening a blueprint in Fusion displays the **Atlas** button.
- Creating, editing, and saving a blueprint persists shapes and rule groups across reload.

### Configuration (`blueprint_config` node)

All project-specific runtime configuration lives on a single Toolkit-deployed CDF node:

- **Schema space:** `dm_sol_blueprint_app` (`BlueprintConfig` container/view, `BlueprintConfig_SOL` data model)
- **Instance space:** `inst_blueprint_app_config` (`blueprint_config` node)

Override values in `config.<env>.yaml` using the variables declared in `default.config.yaml` (view triplets, `blueprint_agent_*`, `blueprint_editors_group` / `blueprint_superusers_group`, `blueprint_fusion_*`, and `blueprint_limits_*`), then run `cdf deploy`. Note that `cdf deploy` overwrites the `blueprint_config` node; one config node per CDF project is supported.

### Migration from `app.json` and the Settings page

Existing Blueprint deployments upgrading to the config-node model will see a setup screen until `blueprint_config` is deployed:

1. Copy your previous view triplets, `accessControl` group IDs (from `app.json` or the legacy DMS `AppSettings` node), and customer settings (vocabulary, report template, risk sections, hidden time series prefixes, rules import sheet names) into `config.<env>.yaml` and `data_modeling/blueprint_config.Node.yaml`.
2. Deploy the updated Toolkit module (`cdf deploy`) so `dm_sol_blueprint_app`, `inst_blueprint_app_config`, and `blueprint_config` exist and the groups have read access to them.
3. Reload the app. The **Settings** page now displays access control groups and view mappings read-only.

---

## Module Structure

```text
modules/tools/apps/blueprint/
├── module.toml                      # Module manifest (dp:blueprint:blueprint)
├── default.config.yaml              # Toolkit variables merged into config.<env>.yaml
├── data_modeling/                   # sp_blueprint_datamodel v10 + BlueprintConfig schema & node
├── auth/
│   └── blueprint.Group.yaml         # Editor and superuser CDF groups
├── agents/
│   └── blueprint-agent.Agent.yaml   # Atlas AI agent definition
├── scripts/                         # Build and type-check entry (build.mjs)
├── src/                             # React/TypeScript application and tests
├── app.json                         # App identity and deploy configuration
├── env.example                      # Environment variable template for local/app deploy
├── package.json                     # Dependencies and npm scripts
├── README.md                        # This file
├── SPEC.md                          # User-visible behaviour specification
├── PRD.md                           # Product requirements
├── App-Brief.md                     # Flows app brief
└── CODEBASE.md                      # Architecture, module map, and gotchas
```

---

## Support

### Development conventions

See [CODEBASE.md](./CODEBASE.md) for the folder map, module map, and known gotchas. Key Blueprint rules:

- **Save guards**: a save must never delete what it could not read. Do not weaken the save guards described in [CODEBASE.md](./CODEBASE.md).
- **View versioning**: `BlueprintComment.View.yaml` stays at `v3` and `AppSettings.View.yaml` stays at `v2`; new fields go in `v4` / `v3`.
- **Customer config**: per-customer behaviour belongs on the `blueprint_config` node (`customer` section), never hard-coded.

### Version history

- **1.4.0**: Undo/redo with named steps, arrange/nudge/cut, drawing tools, Updates tab for annotation and file-version diffs, sheet copies (`BlueprintSheetCopy`), Recently deleted, Duplicate blueprint, per-blueprint URLs, linked drawings, Atlas sidebar integration (`blueprint-agent` runtime `2.0.0`), per-user rule switches, save status/retry guards, and `BlueprintAppDataModel` v10.

### Known limitations & troubleshooting

- **Setup screen on startup**: `blueprint_config` is missing, unreadable, or invalid. Deploy the Toolkit module and confirm the user's group has `dataModels:read` on `dm_sol_blueprint_app` and `dataModelInstances:read` on `inst_blueprint_app_config`.
- **Atlas button / Reports hidden**: `blueprint-agent` must be deployed in CDF and Atlas enabled on the project; otherwise AI entry points stay hidden.
- **Permission errors on save**: verify the user belongs to `blueprint-editors` or `blueprint-superusers` and has blueprint-level `WRITE` access.
- **Documentation**: [SPEC.md](./SPEC.md) · [PRD.md](./PRD.md) · [App-Brief.md](./App-Brief.md) · [CODEBASE.md](./CODEBASE.md)
