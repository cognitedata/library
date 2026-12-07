# Root Cause Analysis

An AI-assisted Cognite Fusion (Flows) app that guides root cause analysis of an industrial asset, plus the Toolkit resources (config node and AI agents) it needs.

## Overview

Without this app, reliability engineers manually search Cognite Data Fusion (CDF) and plant source systems for files, time series, maintenance notifications, and work orders; cross-reference ISO 14224 reliability taxonomies; and assemble root cause analysis reports and canvases from scratch. Root Cause Analysis replaces that with a guided four-step investigation grounded in curated CDF evidence.

> **Deploy the Toolkit resources first.** The app has no in-code defaults. It reads its configuration from one CDF config node (`inst_rca_app_config` / `rca_config`) and calls two AI agents created by this module. Without the config node, the app shows a setup screen instead of the workflow; without the agents, the workflow is blocked with retry. See [Deployment](#deployment).

### Features

- **Unified intake search** – Search assets and maintenance notifications from a single input; selecting a notification prefills the problem description and resolves the linked asset
- **Four-step guided workflow** – Equipment Overview → Data Retrieval → RCA Analysis → Report Export, with step navigation and in-session caching
- **AI-assisted evidence retrieval** – Automatically gathers linked files, time series, notifications, work orders, and related assets via a query-only CDF agent, with curation controls and inline PDF, image, TIFF, Outlook `.msg`, and time-series previews
- **ISO 14224 draft RCA and live cause-map walk** – Streams an ISO 14224-structured draft report with 5-whys tables, clickable `cdf-source-ref` evidence citations, and a live cause-map walk in the sidebar
- **Ask Atlas follow-up** – Opens the Fusion Ask Atlas sidebar seeded with the completed RCA draft via a hosting-app resource
- **Report and Industrial Canvas export** – Print or save a clean multi-page PDF report, or generate an Industrial Canvas with incident summary, 5-whys pathways, notification timeline, and asset context
- **Per-project configuration** – View references, property mappings, agent IDs, canvas spaces, limits, and LLM prompt templates live on the `RCAConfig` node so one app bundle serves every CDF project without a rebuild

### How to use

1. **Intake** – Click **New Investigation**, search for an asset or maintenance notification by ID or name, confirm or edit the problem description, and click **Start investigation**.
2. **Equipment Overview** – Verify the primary asset's properties and review the bundled ISO 14224 equipment class, failure modes, and mechanism reference panels, then click **Start data retrieval**.
3. **Data Retrieval** – Review the files, time series, notifications, work orders, and related assets gathered by the retrieval agent, preview items, exclude irrelevant items from the corpus, and click **Continue to RCA analysis**.
4. **RCA Analysis** – Follow the live ISO 14224 cause-map walk as the analysis agent drafts the report, inspect cited evidence via clickable badges, optionally open **Ask Atlas** for follow-up questions, and click **Export & share RCA**.
5. **Report Export** – Click **Download PDF** to print or save the formatted report, or **Create Industrial Canvas** to publish an interactive canvas in Fusion.

Product goals, personas, and acceptance criteria are in [PRD.md](PRD.md). Feature-level behavior and CDF touchpoints are specified under [`specs/`](specs/); update the matching spec when user-visible behavior or CDF reads/writes change.

Before certifying or handing over the app, fill in [App-Brief.md](App-Brief.md) with your own details (customer, tier, owner, maintainer, support path, users, business value, milestones, user role, problem, and success criteria). Changing the maintainer alias after certification triggers re-certification.

## Module Components

### Toolkit resources

| Resource | Identifier | Purpose |
| --- | --- | --- |
| Schema space | `dm_sol_rca_app` | Holds the config container, view, and data model |
| Config instance space | `inst_rca_app_config` | Holds the config node. Keep it out of scoped write grants. |
| Data model | `RCAConfig_SOL` | Exposes the config view; version comes from `rca_config_version` |
| Container and view | `RCAConfig` | Shape of the config node (`schemaVersion`, `dataModel`, `viewMappings`, `agents`, `canvas`, `solutionTag`, `fusion`, `cluster`, `limits`, `prompts`) |
| Config node | space `inst_rca_app_config`, external id `rca_config` | The app's per-project runtime configuration |
| Data retrieval agent | `{{ rca_data_retrieval_agent_external_id }}` (default `agent_rca_data_retrieval`) | Query-only graph crawl for files, time series, notifications, work orders, and related assets |
| RCA analysis agent | `{{ rca_analysis_agent_external_id }}` (default `agent_rca_analysis`) | Drafts the ISO 14224 RCA report using query, time series datapoints, document ask, and the `navigate_cause_map` client tool |

The config location identifiers (`dm_sol_rca_app`, `inst_rca_app_config`, `RCAConfig_SOL`, `RCAConfig`, `rca_config`) are literals in `data_modeling/` and in [`src/app-config/config-location.ts`](src/app-config/config-location.ts). Renaming them without a matching app release stops the app from finding the node. [`src/app-config/toolkit-drift.test.ts`](src/app-config/toolkit-drift.test.ts) verifies that the YAML resources, `default.config.yaml`, both agent YAMLs, and the test fixture stay aligned.

At startup, the app lists data models in `dm_sol_rca_app` with `allVersions=false` and reads the `RCAConfig` view version from the latest `RCAConfig_SOL`. Bumping `rca_config_version` does not require an app rebuild; bump it only when a top-level property on `RCAConfig` is added or changed, and bump the view and data model together.

`schemaVersion` on the node identifies the content shape (currently `1`). Renaming or removing a key inside a JSON section requires a `schemaVersion` bump and a matching app release.

### Flows app

A React 19 / TypeScript / Vite single-page application built on `@cognite/app-sdk`, `@cognite/sdk`, and `@cognite/aura`. It includes an Industrial Canvas export builder under [`src/canvas-builder/`](src/canvas-builder/) (derived from the Work Package Generator canvas builder; see [`src/canvas-builder/README.md`](src/canvas-builder/README.md)) and in-app viewers for PDFs, diagrams with annotations, images/TIFFs, Outlook `.msg` files, and time series.

## Deployment

### Release flow

Run Cognite Toolkit build and deploy commands from the **root of the customer's Toolkit repo**. Run every Cognite CLI app command (`apps deploy`, `apps sign`, `apps publish`, `apps activate`, `apps skills pull`, `apps status`, `apps submit`) from **this module folder**:

`modules/tools/apps/root_cause_analysis`

Those commands read `app.json` in the current directory. Running them from the repo root fails because `app.json` is not there.

```mermaid
flowchart LR
  A["Download this folder and add it to the Toolkit repo"] --> B["Deploy the Toolkit module"]
  B --> C["Deploy the app"]
  C --> D["Sign, certify, and activate"]
  D --> E["Merge to the main branch"]
```

1. Add `root_cause_analysis` to your Toolkit project (see [Adding the module to a Toolkit project](#adding-the-module-to-a-toolkit-project)).
2. Review the `rca_*` variables in `config.<env>.yaml` and update `viewMappings` in [`data_modeling/rca_config.Node.yaml`](data_modeling/rca_config.Node.yaml) if your project uses views or property names that differ from Cognite Core / Process Industries.
3. From the root of the Toolkit repo, build the module, dry-run the plan, then deploy (see [Build and deploy](#build-and-deploy)).
4. Deploy the app from this module folder (see [Deploy the app](#5-deploy-the-app)).
5. Sign the bundle, certify it for production, publish, and activate (see [Sign, certify, and activate](#6-sign-certify-and-activate)).
6. Merge the module changes to the main branch of the repo that ships this app.

### Prerequisites

- Cognite Toolkit **0.9.x** or later
- `agents = true` under `[alpha_flags]` in the project's `cdf.toml` (the module deploys two AI agents)
- Node **22.12+** and npm **11.10+**, for building and deploying the app
- Access to the npm registry that hosts `@cognite/aura` and `@cognite/app-sdk`
- A CDF project with assets, files, time series, maintenance notifications, and work orders (shipped defaults use `cdf_cdm` and `cdf_idm`), plus the Industrial Canvas data model if canvas export is used (see [Data model, spaces, and permissions](#3-data-model-spaces-and-permissions))

### Adding the module to a Toolkit project

1. Add the module to your Toolkit project (for example with `cdf modules add` and select **Root Cause Analysis**). Its default variables from [`default.config.yaml`](default.config.yaml) are merged into your `config.<env>.yaml`.
2. Review and adjust the `rca_*` variables for your project (see [Variables](#variables)).
3. If your project serves assets, notifications, work orders, files, or time series from custom enterprise views rather than `cdf_cdm` / `cdf_idm`, update the `rca_*_view_*` and `rca_*_data_model_*` variables and align `viewMappings` in [`data_modeling/rca_config.Node.yaml`](data_modeling/rca_config.Node.yaml) and the relation/sort properties in [`agents/`](agents/) (see [Retargeting to a customer data model](#34-retargeting-to-a-customer-data-model)).
4. [Build and deploy](#build-and-deploy) the Toolkit resources.
5. From `modules/tools/apps/root_cause_analysis`, deploy the app, then sign, certify, and activate it (see [Deploy the app](#5-deploy-the-app) and [Sign, certify, and activate](#6-sign-certify-and-activate)).

### Build and deploy

From the root of the Toolkit repo:

```bash
cdf build -c config.<env>.yaml -m root_cause_analysis
cdf deploy --dry-run --verbose
cdf deploy
```

`cdf build` renders the spaces, container, view, data model, config node, and both AI agents using `config.<env>.yaml`. `cdf deploy --dry-run --verbose` prints the resource plan before writing anything. `cdf deploy` applies the resources to CDF.

`cdf deploy` overwrites the `rca_config` node, including any edits made directly in the Fusion UI. Treat this module as the source of truth: change values in `config.<env>.yaml` or `data_modeling/rca_config.Node.yaml` and redeploy. Two installs of this module in one CDF project are not supported.

### Variables

`cdf build` substitutes these variables from `config.<env>.yaml` (defaults live in [`default.config.yaml`](default.config.yaml)). Both `data_modeling/rca_config.Node.yaml` and `agents/*.Agent.yaml` share the view, data model, agent, and resource-URI variables so the app and agents cannot drift.

- `rca_config_version` – Version of `RCAConfig` view and `RCAConfig_SOL` data model (default `v1`)
- `rca_<role>_view_space`, `rca_<role>_view_external_id`, `rca_<role>_view_version` – View coordinates for `asset`, `equipment`, `file`, `file_category`, `time_series`, `diagram_annotation`, `notification`, and `work_order`
- `rca_core_data_model_space`, `rca_core_data_model_external_id`, `rca_core_data_model_version` – Core data model (`cdf_cdm` / `CogniteCore` / `v1`) scoped on the agents' Query tools
- `rca_idm_data_model_space`, `rca_idm_data_model_external_id`, `rca_idm_data_model_version` – Process Industries data model (`cdf_idm` / `CogniteProcessIndustries` / `v1`) scoped on the agents' Query tools
- `rca_canvas_view_version` (default `v7`), `rca_canvas_child_view_version` (default `v1`), `rca_canvas_instance_space` (default `IndustrialCanvasInstanceSpace`) – Industrial Canvas views and target instance space
- `rca_solution_tag_view_version` (default `v1`), `rca_solution_tag_instance_space` (default `SolutionTagsInstanceSpace`) – Shared solution tag view and instance space
- `rca_agent_resource_server_uri` – Hosting-app resource server URI (`<uri>://rca-draft`, default `root-cause-analysis`) shared by the app and the RCA analysis agent instructions
- `rca_fusion_fallback_organization` – Optional Fusion org slug used when the app is not opened on a Fusion hostname; leave `""` when users open the app inside Fusion
- `rca_limits_*` – Catalog caps, search limits, DMS retrieve/upsert/delete batch sizes (1–1000), annotation query limit (1–10000), datapoints limit, and prompt report character cap
- `rca_data_retrieval_agent_external_id`, `_name`, `_description`, `_model` – Identity and model for [`agents/agent_rca_data_retrieval.Agent.yaml`](agents/agent_rca_data_retrieval.Agent.yaml) (default external id `agent_rca_data_retrieval`)
- `rca_analysis_agent_external_id`, `_name`, `_description`, `_model` – Identity and model for [`agents/agent_rca_analysis.Agent.yaml`](agents/agent_rca_analysis.Agent.yaml) (default external id `agent_rca_analysis`)

`viewMappings`, `cluster`, and `prompts` are one-line JSON literals in [`data_modeling/rca_config.Node.yaml`](data_modeling/rca_config.Node.yaml). Prompt templates use runtime `{{token}}` placeholders (for example `{{assetSpace}}` and `{{evidenceSections}}`) that the app fills when building prompts. Because [`data_modeling/rca_config.Node.yaml`](data_modeling/rca_config.Node.yaml) starts with `# rules: ignore[UNRESOLVED-VARIABLE]`, `cdf build` leaves those runtime prompt tokens untouched while substituting every defined `{{ rca_* }}` Toolkit variable.

### Access

This module does not deploy access groups. CDF has no deny rules; keeping `inst_rca_app_config` restricted means excluding it from broad or scoped write grants given to regular users.

- **App users:** `dataModels:read` covering `dm_sol_rca_app` and `dataModelInstances:read` covering `inst_rca_app_config` (plus operational schema/instance spaces and agent capabilities; see [3.3 Capabilities](#33-capabilities)).
- **Config editors:** `dataModelInstances:write` covering `inst_rca_app_config`. Keep this space out of general user write grants so end users cannot alter prompts or view mappings.
- **Deploy principal:** `dataModels:write` and `dataModelInstances:write` on `dm_sol_rca_app` and `inst_rca_app_config`, plus `agents:write` (`all`) to deploy the Toolkit agents.

### Setting up a new CDF project

#### 1. Get the app code

1. Open a terminal in `modules/tools/apps/root_cause_analysis`.
2. Install dependencies (Node 22.12+, npm 11.10+):

   ```bash
   npm install
   ```

3. Optional: copy `env.example` to `.env` for local overrides (such as `PORT` or `DEV_PORT`).
4. Deploy the Toolkit module to your target CDF project first, then start the local HTTPS dev server:

   ```bash
   npm start
   ```

   Open the app from Fusion (or in the browser when testing against a live session). On first run you may be prompted to trust a local HTTPS certificate. Run `npm run build` for a full TypeScript check and production bundle.

#### 2. Point the app at your organization and CDF project

Deploy the Toolkit module first so `inst_rca_app_config` / `rca_config` and both agents exist in the project. At runtime, the app obtains the CDF project and cluster base URL from the signed-in `HostAppAPI` / `CogniteClient` session and derives the Fusion organization from the Fusion hostname (falling back to `fusion.fallbackOrganization` on the config node only outside Fusion).

##### 2.1 CLI deployment (`deployments[0]`)

`app.json` `deployments` is read only by the Cognite CLI when uploading or activating the app bundle — never by the running app. Replace the shipped placeholders (`ORG`, `PROJECT`, `BASE_URL`, `CLIENT_ID`, `SECRET_NAME`) before running CLI deploy commands:

| Field | Purpose |
| --- | --- |
| `org` | Fusion organization slug for the CLI deployment record |
| `project` | Target CDF project name |
| `baseUrl` | CDF API base URL for the project's cluster (for example `https://<cluster>.cognitedata.com`) |
| `deployClientId` | OAuth service principal client ID for non-interactive CI deploys |
| `deploySecretName` | Environment variable name holding the client secret during non-interactive deploys |

##### 2.2 App identity and branding

- **`externalId`** (`app.json`) – Unique Flows application ID in CDF/Fusion (shipped: `root-cause-analysis`). Also used to namespace browser session storage (`useNavigationSessionPersistence.ts`) and as the default `rca_agent_resource_server_uri`.
- **`name`**, **`description`**, **`versionTag`** (`app.json`) – Display metadata and bundle version in Fusion.
- **Branding** – Edit [`src/config/branding.ts`](src/config/branding.ts) and [`src/assets/branding/`](src/assets/branding/) to customize product copy or logos; header logo sizing lives on the `<img>` classes in [`src/components/layout/Navigation.tsx`](src/components/layout/Navigation.tsx). Changing compiled branding requires rebuilding and redeploying the app bundle.

#### 3. Data model, spaces, and permissions

##### 3.1 Views and expected instance relations

With the shipped Cognite Core (`cdf_cdm`) and Process Industries (`cdf_idm`) defaults:

| View key | Shipped view | Expected relationships / use |
| --- | --- | --- |
| `asset` | `cdf_cdm` / `CogniteAsset` / `v1` | Primary asset (intake search + hierarchy root) and parent `CogniteAsset` (`parent` single relation) |
| `equipment` | `cdf_cdm` / `CogniteAsset` / `v1` | Equipment-like child assets (`parent` equals primary asset in the shipped Cognite Core mapping; may point to a distinct equipment view when retargeted) |
| `file` | `cdf_cdm` / `CogniteFile` / `v1` | Evidence files linked via `assets[]` (`containsAny`) and optional `category` |
| `fileCategory` | `cdf_cdm` / `CogniteFileCategory` / `v1` | File category lookup for grouping files |
| `timeSeries` | `cdf_cdm` / `CogniteTimeSeries` / `v1` | Evidence time series linked via `assets[]` (`containsAny`) |
| `notification` | `cdf_idm` / `CogniteNotification` / `v1` | Intake search and evidence notifications linked via `asset` (`equals`, single relation) |
| `workOrder` | `cdf_idm` / `CogniteMaintenanceOrder` / `v1` | Evidence work orders linked via `assets[]` (`containsAny`, list relation) |
| `diagramAnnotation` | `cdf_cdm` / `CogniteDiagramAnnotation` / `v1` | Interactive P&ID / document annotation overlays in the file viewer |
| `incident`, `limsSamplePoint`, `limsResult` | *(optional, omitted)* | Optional views skipped when absent from `dataModel.views` |

##### 3.2 Industrial Canvas (export)

- **Canvas schema space:** `canvas.schemaSpace` (shipped `cdf_industrial_canvas`, views `Canvas` `v7`, `FdmInstanceContainerReference` `v1`, `CanvasAnnotation` `v1`).
- **Created canvases:** written as nodes in `canvas.instanceSpace` (shipped `IndustrialCanvasInstanceSpace`) and tagged with `solutionTag` (`SolutionTagsInstanceSpace` / `rca-troubleshooting-rca`). Keep `solutionTag.externalId` as `rca-troubleshooting-rca` on existing projects so previously exported canvases remain discoverable.

##### 3.3 Capabilities

CDF Data Modeling access is space-scoped rather than view-scoped. Grant end-user capabilities on the schema and instance spaces used by your project:

| Capability | Actions | Scope for the shipped config | Used for |
| --- | --- | --- | --- |
| `dataModels` | `READ` | `dm_sol_rca_app`, `cdf_cdm`, `cdf_idm`, `cdf_industrial_canvas`, `cdf_apps_shared`, `cdf_cdm_units` (plus any custom schema spaces) | Resolving `RCAConfig_SOL`, operational views, canvas views, and agent Query tools |
| `dataModelInstances` | `READ` | `inst_rca_app_config`, operational instance spaces holding assets, files, file categories, time series, notifications, work orders, diagram annotations, plus `IndustrialCanvasInstanceSpace` and `SolutionTagsInstanceSpace` | Reading `rca_config`, intake search, evidence enrichment, diagram overlays, and canvas name-conflict checks |
| `dataModelInstances` | `WRITE` | `inst_rca_app_config` | Config editors and Toolkit deploy identity only |
| `dataModelInstances` | `READ`, `WRITE` | `IndustrialCanvasInstanceSpace`, `SolutionTagsInstanceSpace` | Creating/updating Industrial Canvases and upserting the solution tag on export |
| `agents` | `READ`, `RUN` | `agent_rca_data_retrieval`, `agent_rca_analysis` (or your configured external IDs) | Startup agent availability check, evidence retrieval, RCA draft generation, and Ask Atlas |
| `agents` | `WRITE` | `all` | Toolkit deploy identity only (`cdf deploy`) |
| `userProfiles` | `READ` | Project members | `profiles.me()` for canvas author attribution (falls back to `root-cause-analysis`) |
| `files` | `READ` | Data sets or `all` covering operational files | PDF, image, TIFF, and Outlook `.msg` content previews and `askDocument` agent tool |
| `timeSeries` | `READ` | Data sets, asset roots, or `all` covering operational time series | Time-series chart previews and `queryTimeSeriesDatapoints` agent tool |

##### 3.4 Retargeting to a customer data model

When a customer project stores operational entities in custom enterprise views instead of `cdf_cdm` / `cdf_idm`, do not guess property names:

1. Open **Ask Atlas** (the default Fusion agent, not the RCA agents) in the target customer project and run the discovery prompt below to produce a verified data-model brief from live view schemas and sampled instances.
2. Review the brief: confirm every mapped role cites a real sample `externalId`, `primaryAsset` maps to the asset view (never equipment tags), relation cardinalities match the schema (`single` → `equals`, `list` → `containsAny`), and canvas/preview property lists contain populated fields.
3. Apply the reviewed brief to this module — **no TypeScript code change or app rebuild is required** when remapping existing roles:
   - Update `rca_<role>_view_space`, `rca_<role>_view_external_id`, `rca_<role>_view_version`, and `rca_*_data_model_*` in `config.<env>.yaml` (or [`default.config.yaml`](default.config.yaml)).
   - Update `viewMappings` in [`data_modeling/rca_config.Node.yaml`](data_modeling/rca_config.Node.yaml) (`canvasDisplayProperties`, `previewDisplayProperties`, `instancePreview`, `assetRelations`, `search`, `intake`, `intakeSelection`).
   - If relation property names, cardinalities, or sort fields changed, update the Query instructions and filter/sort examples in [`agents/agent_rca_data_retrieval.Agent.yaml`](agents/agent_rca_data_retrieval.Agent.yaml) and [`agents/agent_rca_analysis.Agent.yaml`](agents/agent_rca_analysis.Agent.yaml).
4. Redeploy the Toolkit module (`cdf build` + `cdf deploy`) and grant `dataModels:read` / `dataModelInstances:read` on every discovered schema and instance space.

<details>
<summary>Ask Atlas data-model discovery prompt</summary>

Open Fusion in the target project, select a Location (if used) that covers operational models and instance spaces, open **Ask Atlas** (default agent), and paste:

```text
You are mapping THIS CDF project's data model onto a fixed set of roles
used by the Cognite Root Cause Analysis (RCA) Flows app.

Do not invent views. Do not add narrative outside the brief structure below.
Use the Query tool: list_views, then get_view_schema for every candidate,
then list_instances (limit 1-3) to confirm relation cardinality and instance spaces.

## Roles to fill (map at most one view per role)

- primaryAsset — ALWAYS the asset view. Intake search + crawl root (hint: CogniteAsset).
  Never map this to CogniteEquipment or to child tags.
- equipment — view used to hydrate related items with type equipment (shipped Cognite Core hint:
  CogniteAsset children with `parent` pointing at the primary). A distinct CogniteEquipment view is
  optional; if absent, map this role to the asset view rather than inventing a separate view.
- file — documents linked to the asset (hint: CogniteFile)
- timeSeries — sensors linked to the asset (hint: CogniteTimeSeries)
- notification — maintenance notification; also an intake starting point (hint: CogniteNotification)
- workOrder — maintenance / activity on the asset (hint: CogniteMaintenanceOrder)
- fileCategory — optional file category lookup (hint: CogniteFileCategory). Do NOT prove
  with list_instances first; follow `category` (or equivalent) on sampled files, then retrieve_instances

Do NOT invent a relatedEquipment role. Related assets are hops (step 5), not a view.
The related_assets bucket may contain asset-view instances, equipment-view instances, or both.

If this project uses custom views that fill the same role, prefer those over Core CDM
when they are what operators actually use. If both exist, pick the operator-facing view
and mention the unused Core view in notes.

## Method

1. list_views. Keep views whose names/descriptions match the roles
   (asset, equipment, file, time series, notification, work order, activity, maintenance).
   Ignore canvas, 3D, unit, and annotation views.
2. For each candidate: get_view_schema. Record:
   - space, externalId, version
   - parent data model (space, externalId, version) if the tool returns it
   - properties usable as title / description / status / dates
   - direct relations that could point at the primary asset (property name)
   - whether that relation is a single direct relation or a list
3. Sample anchor roles first (primaryAsset, equipment, file, timeSeries,
   notification, workOrder): list_instances limit 3.
   - View space is not instance space. Nodes often live in a customer space even when
     the view is in cdf_cdm / cdf_idm.
   - If the first list_instances returns 0 rows, retry in every instance space already
     seen on other anchor roles, then with the widest instance-space scope the
     Query tool allows. Include spaces seen in relation targets.
   - Confirm the asset-link property is populated when the view has one.
   - Record distinct instance spaces from both returned instances and all populated direct-relation targets.
   - Infer cardinality from schema, not from one row. If schema says list,
     filter must be containsAny. If single, equals.
4. Discover lookup roles (such as fileCategory) by following references from sampled anchor
   instances using retrieve_instances rather than listing the lookup view first.
5. Related-asset hops (only if primaryAsset is mapped):
   - parent: property on the primaryAsset view that points at another asset (often `parent`). Output type "asset".
   - children: reverse of parent (asset-view instances whose `parent` = primary). Output type "asset".
   - equipment: in the shipped Cognite Core mapping, use the asset-view children whose `parent`
     equals the primary and output type "equipment". If a distinct equipment role is mapped,
     list equipment-view instances whose link property points at the primary.
6. If you cannot map a role after schema plus samples and following refs from anchors,
   put it in Gaps. Do not guess property names.
7. Fill Canvas properties (4-8 fields populated on a majority of samples), Related-asset preview
   (`all scalars` or a populated property list), and Instance preview priority properties from sampled instances.

## Output

Reply using the headings and bullet lists below only (no code fence, no markdown tables; use `n/a` when not applicable):

# RCA data-model brief

## Tenant
- Instance spaces (nodes):
- Schema spaces (views):

## Role: `<role>`
- Confidence: high | medium | low
- View space:
- View externalId:
- View version:
- Data model space:
- Data model externalId:
- Data model version:
- Link property:
- Link cardinality: single | list
- Link filter: equals | containsAny
- Parent relation property:
- Parent cardinality:
- Display name properties:
- Description property:
- Search properties:
- Title property:
- Status property:
- Date properties:
- Sort property:
- Sort direction:
- Canvas properties:
- Related-asset preview properties:
- Instance preview priority properties:
- Evidence:
- Notes:

## Gaps
- `<role>` — candidate views: …; reason: …
```

</details>

#### 4. AI agents

Unlike apps that create an agent at runtime, Root Cause Analysis deploys two dedicated CDF AI agents via Cognite Toolkit ([`agents/agent_rca_data_retrieval.Agent.yaml`](agents/agent_rca_data_retrieval.Agent.yaml) and [`agents/agent_rca_analysis.Agent.yaml`](agents/agent_rca_analysis.Agent.yaml)):

1. **`agent_rca_data_retrieval`** – Runs a deterministic one-hop graph crawl using the Query tool only and returns JSON buckets (`files`, `time_series`, `notifications`, `work_orders`, `related_assets`).
2. **`agent_rca_analysis`** – Runs programmatic multi-turn chat with the `navigate_cause_map` client tool, `queryTimeSeriesDatapoints`, and `askDocument`, and reads `<resourceServerUri>://rca-draft` when opened in Ask Atlas.

On startup (after `AppConfigGate` loads `rca_config`), `AgentAvailabilityGate` calls `/ai/agents/byids` for `config.agents.dataRetrievalExternalId` and `config.agents.rcaAnalysisExternalId`. If either agent is missing or inaccessible, the app blocks the workflow and offers **Retry**.

#### 5. Deploy the app

##### 5.1 Interactive (local)

From `modules/tools/apps/root_cause_analysis`:

```bash
npm run deploy
```

This runs `npx @cognite/cli@latest apps deploy --interactive`. Useful flags:

- `-d 0` – Use the first deployment target in `app.json`
- `-d <project-name>` – Use a specific project
- `--skip-build` – Deploy without rebuilding

##### 5.2 Non-interactive

From `modules/tools/apps/root_cause_analysis` (not the library repo root):

- Set `deployClientId` and `deploySecretName` in `app.json` to match your CI secrets.
- Export the client secret in the environment variable named by `deploySecretName`.
- Run the Cognite CLI without `--interactive`:

  ```bash
  npx @cognite/cli@latest apps deploy
  ```

##### 5.3 Private npm packages

The committed `.npmrc` sets `legacy-peer-deps=true` and `engine-strict=true`. If your npm registry requires authentication for `@cognite/aura` or `@cognite/app-sdk`, configure the token in your user `~/.npmrc` or `NODE_AUTH_TOKEN` in CI. Never commit a token.

#### 6. Sign, certify, and activate

Uploading the app leaves the version as a `DRAFT`. Publishing to a CDF project requires a developer signature; publishing to a production project also requires Cognite's application certification signature. Follow [Signing Flows custom apps from the CLI](https://docs.cognite.com/cdf/flows/guides/code-signing) and [Certifying a Flows custom app for production](https://docs.cognite.com/cdf/flows/guides/application-certification).

Run every command below from `modules/tools/apps/root_cause_analysis`. You need a registered signing key (`npx @cognite/cli@latest keys generate --interactive`) and [builder certification](https://docs.cognite.com/cdf/flows/guides/builder-certification.md).

##### 6.1 Pull builder skills

```bash
npx @cognite/cli@latest apps skills pull
```

In Cursor or Claude Code, run the Flows certification skills in order:

| Skill | What it produces |
| --- | --- |
| `/flows-app-brief` | `App-Brief.md` at the module root with required deployment fields filled in |
| `/flows-code-review` | `reviews/code-review/feedback-round-N/` (`Must Fix open: 0`) |
| `/flows-design-review` | `reviews/design-review/feedback-round-N/` (target average **3.8** or higher) |
| `/flows-external-app-submit` | Verifies the gates above, then runs `apps submit` |

##### 6.2 Sign

`apps deploy` saves the uploaded bundle at `.cognite-bundles/<externalId>-<versionTag>.zip` (git-ignored; do not commit).

```bash
npx @cognite/cli@latest apps sign
npx @cognite/cli@latest apps status .
```

##### 6.3 Certify for production

Skip this step for a Dev-status project and go to [6.4 Publish and activate](#64-publish-and-activate).

With a clean git working tree after `apps deploy` and `apps sign`:

```bash
npx @cognite/cli@latest apps submit
```

When Cognite approves the submission, place the returned `<bundle>.zip.cert.sig` beside `<bundle>.zip.dev.sig` in `.cognite-bundles/` (do not commit `.cert.sig`).

##### 6.4 Publish and activate

```bash
npx @cognite/cli@latest apps publish .
npx @cognite/cli@latest apps activate
npx @cognite/cli@latest apps status .
```

`apps status .` should report **PUBLISHED** and each required signature as **VALID**. Any subsequent rebuild or version change requires re-running `apps deploy`, `apps sign`, and `apps publish` (plus recertification for production).

#### 7. Quick verification checklist

- [ ] Toolkit module is deployed (`cdf build` + `cdf deploy`), and app users can read `dm_sol_rca_app` and `inst_rca_app_config`.
- [ ] Both agents (`agent_rca_data_retrieval` and `agent_rca_analysis`, or your configured IDs) exist in CDF AI Agents and users have `agents:read` and `agents:run`.
- [ ] `app.json` `deployments[0]` matches the target org, project, and cluster base URL.
- [ ] Operational instance spaces and schema spaces are included in end-user `dataModelInstances:read` and `dataModels:read` grants.
- [ ] Representative assets have linked files, time series, notifications, or work orders matching the configured `viewMappings` and agent instructions.
- [ ] Opening the app in Fusion passes `AppConfigGate` and `AgentAvailabilityGate`, completes intake → Data Retrieval → RCA Analysis, and renders clickable citations.
- [ ] (Optional) **Create Industrial Canvas** creates a canvas in `IndustrialCanvasInstanceSpace` and opens the Fusion canvas link.
- [ ] `apps status .` shows **PUBLISHED** with **VALID** developer (and production certification) signatures, and the version is activated.

### Editing the config node

Edit [`data_modeling/rca_config.Node.yaml`](data_modeling/rca_config.Node.yaml) (or the `rca_*` variables in `config.<env>.yaml`) and run `cdf build` + `cdf deploy`. **No JavaScript rebuild is needed** when changing:

- View coordinates (`dataModel.views.*`) and per-view property names or relation cardinalities (`viewMappings.*`)
- Optional views (`incident`, `limsSamplePoint`, `limsResult` — omitted by default; skipped when absent)
- Agent external IDs (`agents.dataRetrievalExternalId`, `agents.rcaAnalysisExternalId`) and `agents.resourceServerUri`
- Industrial Canvas and solution-tag spaces or view versions (`canvas.*`, `solutionTag.*`)
- Fusion host suffix, workspace slugs, `fusion.fallbackOrganization`, and `cluster` host aliases
- Record caps, search limits, and DMS batch sizes (`limits.*`)
- LLM prompt instruction text (`prompts.*`), as long as each template keeps its required `{{token}}` placeholders and adds no unknown placeholders (enforced by [`src/app-config/schema.ts`](src/app-config/schema.ts))

When a rebuild **is** required:

- Changing branding, logos, icons, UI labels, chip formatters, ISO 14224 reference data, or adding a new evidence/intake type in code
- Renaming or removing a property inside a config JSON section (`schemaVersion` bump)

Bump `rca_config_version` only when adding or changing a top-level property on `RCAConfig.Container.yaml` / `RCAConfig.View.yaml`, and bump `RCAConfig.View.yaml` and `RCAConfig_SOL.DataModel.yaml` together.

| Property | Change per customer? | Purpose / shipped default |
| --- | --- | --- |
| `schemaVersion` | Never (app contract) | `1` |
| `dataModel.views.*` | If views differ | Required: `asset`, `equipment`, `file`, `fileCategory`, `timeSeries`, `notification`, `workOrder`, `diagramAnnotation`; optional: `incident`, `limsSamplePoint`, `limsResult` |
| `viewMappings.*` | If property names differ | Per-view `canvasDisplayProperties`, `previewDisplayProperties` (`null` = all scalars), `instancePreview`, `assetRelations`, `search`, `intake`, `intakeSelection` |
| `agents` | If agent IDs differ | `agent_rca_data_retrieval`, `agent_rca_analysis`, `resourceServerUri: "root-cause-analysis"` |
| `canvas` | If canvas spaces/versions differ | `cdf_industrial_canvas` (`Canvas` `v7`, child views `v1`), `IndustrialCanvasInstanceSpace` |
| `solutionTag` | Rarely | `cdf_apps_shared` / `CogniteSolutionTag` / `v1`, `SolutionTagsInstanceSpace`, `rca-troubleshooting-rca` |
| `fusion` | Outside standard Fusion hosts | `.fusion.cognite.com`, workspaces `industrial-tools`, `fallbackOrganization: ""` |
| `cluster` | Rarely | `apiHostSuffix: "cognitedata.com"`, `hostAliases: { "api.cognitedata.com": "api" }` |
| `limits` | Optional tuning | Catalog caps, search limits, DMS batch sizes (1–1000), `annotationQueryLimit` (1–10000), `datapointsLimit`, `maxPromptReportChars` |
| `prompts` | Optional prompt tuning | 10 prompt templates (`rcaAnalysis*`, `evidenceRetrieval`, `canvasLayout`, `timeSeriesSelection`, `askAtlas*`) validated against `PROMPT_PLACEHOLDERS` |

## Module Structure

```text
root_cause_analysis/
├── module.toml                 # Toolkit module definition (dp:root_cause_analysis:root_cause_analysis)
├── default.config.yaml         # Default rca_* Toolkit variables
├── agents/                     # Toolkit AI agents (data retrieval and RCA analysis)
├── data_modeling/              # Spaces, RCAConfig container/view/data model, rca_config node
├── app.json                    # Flows app identity and CLI deployment target placeholders
├── manifest.json               # Host CSP network permissions (Google Fonts)
├── PRD.md                      # Product requirements, workflow, and personas
├── App-Brief.md                # Certification brief template
├── AGENTS.md                   # Coding standards and spec-kit workflow
├── CLAUDE.md                   # Agent instructions pointer
├── specs/                      # Spec-kit feature specifications (001–007)
├── src/
│   ├── __mocks__/              # Shared test fixtures (including app-config.fixture.json)
│   ├── app-config/             # Loads, validates (Zod), and gates on the RCAConfig node
│   ├── assets/                 # Branding SVGs and ISO 14224 merged cause maps
│   ├── canvas-builder/         # Vendored Industrial Canvas writer (see src/canvas-builder/README.md)
│   ├── cognite-file-viewer/    # PDF, diagram annotation, image, TIFF, and Outlook .msg viewers
│   ├── components/             # UI components (equipment, evidence, incident, layout, rca, ui)
│   ├── config/                 # Static UI branding configuration
│   ├── contexts/               # Navigation and host-app providers
│   ├── data/                   # Bundled ISO 14224 reference profiles and annex tables
│   ├── hooks/                  # ViewModels and data/preview hooks
│   ├── pages/                  # Landing, IncidentIntake, EquipmentOverview, DataRetrieval, RCAAnalysis, ReportGeneration
│   ├── services/               # CDF queries, view getters, evidence registry, agent chat, canvas layout
│   ├── shared/                 # Concurrency semaphore (cdfTaskRunner) and shared helpers
│   ├── stores/                 # Live cause-map store
│   ├── test/                   # Test helpers and mock CogniteClient
│   ├── types/                  # Domain types
│   └── utils/                  # Fusion deep links, datapoint helpers, formatting
├── scripts/                    # Build runner (build.mjs) and ESLint TypeScript 6 preload
└── package.json
```

### Key technologies

- **React 19**, **TypeScript 7**, **Vite 8**, **Tailwind CSS v4**
- **TanStack React Query** (data fetching) and React context (`NavigationProvider`, `AppConfigProvider`)
- **Zod** (`z.strictObject` validation in [`src/app-config/schema.ts`](src/app-config/schema.ts)) – Validates every section and prompt placeholder on the `RCAConfig` node and reports all issues at once (`RCAConfig.<path>: <message>`). Using Zod instead of a hand-written parser is a deliberate choice compared with Work Package Generator.
- **`@cognite/sdk`** (CDF client), **`@cognite/app-sdk`** (Flows hosting, auth, and Ask Atlas PAIA integration), **`@cognite/aura`** (design system via per-component subpath imports; Google Fonts allowed in `manifest.json`)
- **Document & media viewers** – `react-pdf` (`pdfjs-dist`), `@kenjiuno/msgreader-web-ng` + `dompurify` (Outlook `.msg` emails), `utif` (TIFF images), and DMS `CogniteDiagramAnnotation` overlays
- **Canvas builder** – Vendored Industrial Canvas writer under [`src/canvas-builder/`](src/canvas-builder/); see [`src/canvas-builder/README.md`](src/canvas-builder/README.md)
- **Vitest** (unit/integration tests + v8 coverage), **Biome** (lint, format, import sorting), **ESLint** (`aura/no-overriding-styles` only, via `scripts/eslint-ts6-preload.cjs`)

### Scripts

| Command | Description |
| --- | --- |
| `npm start` / `npm run dev` | Start local HTTPS Vite dev server |
| `npm run build` | TypeScript check (`tsc --noEmit`) and production Vite build |
| `npm run preview` | Serve production build locally |
| `npm test` | Run Vitest suite once |
| `npm run test:watch` | Run Vitest in watch mode |
| `npm run test:ui` | Open Vitest UI |
| `npm run test:coverage` | Run Vitest with v8 coverage thresholds |
| `npm run lint` | Lint and check formatting/imports with Biome |
| `npm run lint:aura` | Check Aura style-override rules with ESLint |
| `npm run lint:fix` | Apply safe Biome fixes |
| `npm run format` / `npm run format:check` | Write / verify formatting with Biome |
| `npm run type-check` | Run TypeScript project check only |
| `npm run deploy` | Interactive Flows app deploy via `@cognite/cli` |
| `npm run activate` | Interactive Flows app activation via `@cognite/cli` |
| `npm run setup-https` | Configure local HTTPS via `@cognite/cli` |

### Development conventions

Full coding standards, dependency-injection patterns, ViewModel structure, and test-first rules live in [AGENTS.md](AGENTS.md):

- **Config holds data, code keeps behaviour.** View coordinates, property names, agent IDs, canvas spaces, limits, and prompt templates live on `rca_config` and are read via `useAppConfig()` (hooks/components) or `resolveAppConfig(override?)` (services). UI labels, icons, storage keys, chip formatters, and `instanceKind` stay in [`src/services/cdfViews.ts`](src/services/cdfViews.ts) (`VIEW_UI`). Never read config at module import time.
- **Validate config with Zod.** Section schemas in [`src/app-config/schema.ts`](src/app-config/schema.ts) use `z.strictObject` so unknown keys inside sections fail fast while unknown top-level view properties are ignored.
- **All CDF calls go through `cdfTaskRunner`** (`@/shared/utils/semaphore`), and every new module with logic includes a `*.test.ts(x)` file in the same change.

### Extending the app

#### Adding an evidence type

Use this when Data Retrieval should gather a new bucket of CDF instances alongside files, time series, notifications, and work orders. Canonical checklist: [`specs/004-data-retrieval/spec.md` → Registry](specs/004-data-retrieval/spec.md#registry).

1. Add a row to `DATA_RETRIEVAL_REF_RESOURCE_DEFS_CONST` in [`src/services/dataRetrievalTypes.ts`](src/services/dataRetrievalTypes.ts) and add matching fields on `ParsedEvidenceRefs` and `EnrichedEvidenceRefs` (enforced at compile time by `_registrySyncCheck`).
2. Add the view coordinates and `viewMappings` entry to [`data_modeling/rca_config.Node.yaml`](data_modeling/rca_config.Node.yaml), [`default.config.yaml`](default.config.yaml), [`src/app-config/schema.ts`](src/app-config/schema.ts), and [`src/__mocks__/app-config.fixture.json`](src/__mocks__/app-config.fixture.json).
3. In [`src/services/cdfViews.ts`](src/services/cdfViews.ts), add UI metadata to `VIEW_UI` and, if introducing a new `InstanceKind`, extend `InstanceKind` and `INSTANCE_RETRIEVAL_KEYS` (plus `CANVAS_VIEW_KEYS` / `INSTANCE_PREVIEW_VIEW_KEYS` where applicable).
4. Update [`agents/agent_rca_data_retrieval.Agent.yaml`](agents/agent_rca_data_retrieval.Agent.yaml) so the agent populates the new JSON bucket, then redeploy the Toolkit module.
5. Add unit tests (`dataRetrievalTypes.test.ts`, `toolkit-drift.test.ts`, and `enrichEvidence.test.ts` / `evidenceRetrievalAgent.test.ts` as needed) and update [`specs/004-data-retrieval/spec.md`](specs/004-data-retrieval/spec.md).

#### Adding an intake starting-point type

Use this when investigation intake should accept a new selectable starting entity alongside assets and notifications (for example impact incidents). Canonical guide: [`specs/002-asset-intake/spec.md`](specs/002-asset-intake/spec.md).

1. Configure the view on `RCAConfig` (`dataModel.views` and `viewMappings.<key>.intakeSelection` in [`data_modeling/rca_config.Node.yaml`](data_modeling/rca_config.Node.yaml)) and ensure `VIEW_UI` and `INTAKE_SELECTION_KEYS` in [`src/services/cdfViews.ts`](src/services/cdfViews.ts) include the kind (`badgeVariant`, `clearLabel`, `searchSectionLabel`, and optional `formatDetail` / `formatSubDetail`).
2. If the type needs a new badge color or icon, add a variant to [`src/services/sourceRefBadgeStyles.ts`](src/services/sourceRefBadgeStyles.ts).
3. Add a search service and mapper, extend [`src/hooks/useIntakeEntrySearch.ts`](src/hooks/useIntakeEntrySearch.ts) (`IntakeEntrySearchResult`), and extend [`src/types/startingPoint.ts`](src/types/startingPoint.ts) (plus [`src/services/investigationSessionKey.ts`](src/services/investigationSessionKey.ts) if it participates in session identity).
4. Add a fields adapter in [`src/services/intakeSelection.ts`](src/services/intakeSelection.ts) and render chips with [`SelectionDetailBadge`](src/components/incident/SelectionDetailBadge.tsx).
5. Add tests (`intakeSelection.test.ts`, `cdfViews.test.ts`, UI tests) and update [`specs/002-asset-intake/spec.md`](specs/002-asset-intake/spec.md).

## Support

### Known limitations

- **Private-link or custom Fusion hosts.** Organization detection matches `fusion.hostSuffix` (shipped `.fusion.cognite.com`). On custom hosts, update `fusion.hostSuffix` or set `fusion.fallbackOrganization` on `rca_config`.
- **Theming and branding.** Aura theme tokens and `src/config/branding.ts` assets are compiled at build time; changing them requires a rebuild.
- **Fonts.** `@cognite/aura` loads Inter, Space Grotesk, and Source Code Pro from `fonts.googleapis.com` (allowed in `manifest.json`).
- **Document pan controls.** Panning a zoomed PDF or image uses pointer middle-drag, touch, or wheel; dedicated keyboard pan buttons are not included.

### Troubleshooting

#### Setup screen (`AppConfigGate`)

When the config node cannot be loaded or validated at startup, `AppConfigGate` blocks the app and displays one of these screens:

| Screen title (`error.kind`) | Cause | Fix |
| --- | --- | --- |
| **Root Cause Analysis is not set up** (`schemaMissing`) | `RCAConfig_SOL` data model or `RCAConfig` view was not found in `dm_sol_rca_app` | Build and deploy the `root_cause_analysis` Toolkit module (`cdf build` + `cdf deploy`) to this CDF project |
| **Root Cause Analysis config was not found** (`notFound`) | Schema exists, but node `inst_rca_app_config` / `rca_config` is missing | Deploy `data_modeling/rca_config.Node.yaml` via `cdf deploy` |
| **You can't read the Root Cause Analysis config** (`forbidden`) | Signed-in user received HTTP 403 reading the model or node | Grant `dataModels:read` on `dm_sol_rca_app` and `dataModelInstances:read` on `inst_rca_app_config` |
| **This config version is not supported** (`unsupportedVersion`) | `schemaVersion` on `rca_config` is not `1` | Deploy a matching version of the `root_cause_analysis` Toolkit module and Flows app |
| **The Root Cause Analysis config is invalid** (`invalid`) | One or more `RCAConfig.<path>` Zod validation checks failed (missing required key, out-of-range limit, or missing/unknown `{{token}}` prompt placeholder) | Fix the listed paths in `data_modeling/rca_config.Node.yaml` (or `config.<env>.yaml`), run `cdf build` + `cdf deploy`, and click **Retry** |
| **The config could not be loaded** (`network`) | Transient network or CDF API error | Check connectivity and project status, then click **Retry** |

#### Other common issues

- **Agent availability gate blocks startup** – Confirm `agent_rca_data_retrieval` and `agent_rca_analysis` (or the IDs in `rca_config.agents`) are deployed via Toolkit and your user has `agents:read` and `agents:run`.
- **Evidence tabs are empty when CDF has data** – Verify `dataModelInstances:read` covers all operational instance spaces (not just `cdf_cdm` / `cdf_idm` schema spaces) and check `equals` vs `containsAny` relation cardinality in `viewMappings` and `agents/agent_rca_data_retrieval.Agent.yaml`.
- **SSL prompt on first local run** – Accept the local certificate prompt (`npm run setup-https` if needed).
- **Port in use** – Set `PORT=3002` (or another port) in `.env`.
- **Build fails** – Run `npm run type-check` to inspect TypeScript errors; if needed, remove `node_modules` and reinstall with `npm install`.

### Dependencies

- **`@kenjiuno/msgreader-web-ng` (`0.3.0-alpha1`, newest available pre-release):** Used to parse Outlook `.msg` files client-side in `src/cognite-file-viewer/parseOutlookMsg.ts` (it is the browser-compatible successor to `@kenjiuno/msgreader` without Node polyfills). Check [npm (`@kenjiuno/msgreader-web-ng`)](https://www.npmjs.com/package/@kenjiuno/msgreader-web-ng) periodically and upgrade to a stable release once published.
- **`typescript6` (`npm:typescript@6.0.2`):** Intentional package alias used by `scripts/eslint-ts6-preload.cjs` for the `lint:aura` ESLint preload. Keep pinned at `6.0.2` rather than upgrading to TypeScript 7.

### Resources

- [Cognite Data Fusion docs](https://docs.cognite.com)
- [Cognite SDK (TypeScript)](https://docs.cognite.com/sdks/typescript/)
- [Cognite App SDK](https://www.npmjs.com/package/@cognite/app-sdk)
- [Cognite Toolkit](https://docs.cognite.com/cdf/deploy/cdf_toolkit)
- [Signing Flows custom apps from the CLI](https://docs.cognite.com/cdf/flows/guides/code-signing)
- [About builder skills](https://docs.cognite.com/cdf/flows/concepts/skills)
- [Certifying a Flows custom app for production](https://docs.cognite.com/cdf/flows/guides/application-certification)
