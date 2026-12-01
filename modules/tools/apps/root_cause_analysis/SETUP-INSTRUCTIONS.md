# Asset RCA — setup for a new CDF project

This guide walks through taking the app from source control, pointing it at your Cognite organization and CDF project, satisfying data model and AI agent requirements, and deploying the Flows app plus CDF agents.

For local development basics, see [README.md](./README.md). For product scope and acceptance criteria, see [PRD.md](./PRD.md).

---

## Quickstart (existing model + existing agents)

Use this path when you want to deploy what is already in this repo without changing data models, agent names, or ACL design.

Before running quickstart commands, complete the install/auth setup in [§1 Prerequisites](#1-prerequisites): Node/npm and Cognite Toolkit (`cdf` CLI).

**What this quickstart assumes**

- Your target project already has the needed CDM/IDM data and permissions model.
- You will keep default agent IDs: `rca-data-retrieval` and `rca-analysis`.
- You only need to retarget deployment config and run deploy commands.

**60-second preflight (recommended)**

- Confirm you can authenticate for both app deploy and Toolkit deploy in the target org/project.
- Confirm your target project already contains representative assets and linked evidence (files/time series/notifications/work orders), so the smoke test validates real behavior.
- Confirm required capabilities in [§1 Prerequisites](#1-prerequisites) are already granted for end users and deploy identities.

1. **Install and verify local tooling**
  ```bash
  npm install
  npm test
  npm run build
  ```
2. **Update app deployment target**
  - Edit `[app.json](./app.json)` and set `deployments[].org`, `deployments[].project`, `deployments[].baseUrl`.
  - If using CI/non-interactive deploy, ensure `deployClientId` and `deploySecretName` are correct for your environment.
3. **Point Toolkit to the same CDF project**
  - Edit `[toolkit/config.dev.yaml](./toolkit/config.dev.yaml)` and/or `[toolkit/config.prod.yaml](./toolkit/config.prod.yaml)`:
    - `environment.project: <same project as app.json deployment>`
4. **Authenticate Toolkit**
  ```bash
  cd toolkit
  cp env.template .env   # or run: cdf auth init
  cdf auth verify
  cd ..
  ```
5. **Deploy agents from repo defaults**
  ```bash
  npm run deploy:agents
  ```
6. **Deploy the Flows app as Draft (testable build)**
  ```bash
  npm run deploy:app
  ```
  Or full stack in one command:
  ```bash
  npm run deploy
  ```
7. **Smoke test the Draft in Fusion**
  - Follow the app link printed by `apps deploy` / `npm run deploy:app`.
  - If you miss the link, run deploy again with `--interactive` and copy the printed URL, or open the app from Fusion **Custom apps** in the same `org/project`.
  - Run one full investigation: New Investigation -> Data Retrieval -> RCA Analysis.
  - Confirm both agents respond and evidence appears.
8. **Publish and activate after validation**
  - Fast path (publish + activate in one step):
    ```bash
    npx @cognite/cli@latest apps activate . --interactive
    ```
  - Split path (if you want an explicit publish gate):
    ```bash
    npx @cognite/cli@latest apps publish . --interactive
    npx @cognite/cli@latest apps activate . --interactive
    ```
  - Optional status check:
    ```bash
    npx @cognite/cli@latest apps status . --interactive
    ```

If this flow works, you can skip the deeper customization sections for now. If the tenant does not use default CDM/IDM views, start at [§4.5](#45-discover-a-data-model-brief-with-ask-atlas) (Ask Atlas brief) then [§4.7](#47-apply-the-brief-in-this-repo).

---



## 1. Prerequisites

- **Node.js** 20+ and **npm** 11+ (see `package.json` `engines`).
- **Cognite Toolkit** (`cdf` CLI) for agent deployment.
- Access to the **target CDF project** with the CDF capabilities in the table below.
- An **OAuth application (client)** for Flows app deploy (interactive or CI).

Grant **end-user** rows to Fusion users; **developer / pipeline** rows to identities that run Toolkit and `apps deploy`.

CDF access is **space-scoped** (not view-scoped): grant each capability on the space IDs listed below, or use **All** where noted. The instance and schema spaces in this section and the table are this repo’s default project (`app.json` deployment: `cog-demos` / `atlas-demo`). Do not copy those IDs into another tenant.

This deployment targets Cognite Core views (`cdf_cdm`) plus IDM notifications and work orders (`cdf_idm`). Asset/file/time-series **instance** spaces: `valhall-assets`, `valhall-files`, `valhall-tags`. Work-order (`CogniteMaintenanceOrder`) instances: `valhall-events`. Notification instances: `sp_dm_trigger_test`, `dmu_rmdm_instances` (not `valhall-events`). Schema spaces: `cdf_cdm`, `cdf_idm`. File-category instance space was unconfirmed in the brief. When retargeting, follow [§4.5](#45-discover-a-data-model-brief-with-ask-atlas)–[§4.7](#47-apply-the-brief-in-this-repo) (Ask Atlas brief → code + agent YAML), then grant the brief’s `instance_spaces` and `schema_spaces` in Access Management.


| Capability                 | Action  | Scope                                                                                                                                                                                                                                                                                                                                 | Why needed                                                                                    | Who                  |
| -------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- | -------------------- |
| `datamodelinstances:read`  | `READ`  | `valhall-assets`, `valhall-events`, `valhall-files`, `valhall-tags`, `sp_dm_trigger_test`, `dmu_rmdm_instances`, `IndustrialCanvasInstanceSpace` (+ any extra instance spaces from your deployment)                                                                                                                               | Assets, files, time series, notifications, work orders; canvas name-conflict check            | End user             |
| `datamodelinstances:write` | `WRITE` | `IndustrialCanvasInstanceSpace`                                                                                                                                                                                                                                                                                                       | **Create Industrial Canvas** export (skip if PDF-only)                                        | End user             |
| `datamodels:read`          | `READ`  | `cdf_cdm`, `cdf_idm`, `cdf_industrial_canvas`, `cdf_cdm_units` (+ retargeted spaces from `views.ts` / `cdfViews.ts`)                                                                                                                                                                                                               | View schema for instance queries and agent Query tools                                        | End user             |
| `files:read`               | `READ`  | Data sets or **All**                                                                                                 | File preview and download                                                                     | End user             |
| `timeseries:read`          | `READ`  | Data sets, asset roots, or **All**                                                                                   | Time-series chart preview                                                                     | End user             |
| `agents:read`              | `READ`  | `rca-data-retrieval`, `rca-analysis` (or IDs in `[app.json](./app.json)` `application.defaultAgentIds`)              | Agent availability check on startup                                                           | End user             |
| `agents:run`               | `RUN`   | Same agents as `agents:read`                                                                                         | Data retrieval and RCA analysis chat                                                          | End user             |
| `agents:write`             | `WRITE` | **All**                                                                                                              | Deploy agents (`npm run deploy:agents`)                                                       | Developer / pipeline |
| Apps deploy                | —       | Fusion org + CDF project in `[app.json](./app.json)` `deployments[]`                                                 | Register the Flows app bundle                                                                 | Developer / pipeline |


**Views queried by the app** (API filters only — not ACL scope): `CogniteAsset`, `CogniteFile`, `CogniteTimeSeries`, `CogniteFileCategory` (`cdf_cdm`); `CogniteNotification`, `CogniteMaintenanceOrder` (`cdf_idm`) — see [`views.ts`](./src/services/views.ts) and [`cdfViews.ts`](./src/services/cdfViews.ts); canvas views in `cdf_industrial_canvas` ([`config.ts`](./src/work_package_backend/config.ts)). The **primary** and default Valhall equipment-like related items use the `CogniteAsset` view. Notifications use `CogniteNotification.asset` (`equals`). Work orders use `CogniteMaintenanceOrder.assets` (`containsAny`).

Atlas AI requires a separate license. See [CDF access capabilities](https://docs.cognite.com/cdf/access/guides/capabilities).

---



## 2. Get the code

1. Clone the repository that contains the `root-cause-analysis` folder.
2. Open a terminal in the app directory:
  ```bash
   cd root-cause-analysis
  ```
3. Install dependencies:
  ```bash
   npm install
  ```
4. Start locally (Fusion dev integration):
  ```bash
   npm start
  ```
   Open the app from Fusion when the dev server is ready. See [Flows: running locally](https://docs.cognite.com/cdf/flows/guides/running-locally) for certificate or host-connection issues.
5. Quality checks:
  ```bash
   npm test
   npm run lint
   npm run build
  ```

---



## 3. Point the app at your organization and CDF project



### 3.1 `app.json` — Fusion deployment target

Edit `[app.json](./app.json)`:


| Field                 | What to change                                                        |
| --------------------- | --------------------------------------------------------------------- |
| `name`, `description` | Display strings in Fusion (optional).                                 |
| `externalId`          | Unique app id in the target project (default: `rca-troubleshooting`). |
| `versionTag`          | Bump per release (e.g. `1.0.0`).                                      |
| `infra`               | Must be `"appsApi"` for Flows Apps API hosting.                       |
| `deployments[]`       | One object per environment.                                           |


For each deployment object:


| Field              | Purpose                                                                    |
| ------------------ | -------------------------------------------------------------------------- |
| `org`              | Fusion organization slug (e.g. `cog-demos`).                               |
| `project`          | CDF project name (e.g. `atlas-demo`).                                      |
| `baseUrl`          | CDF API base for that cluster, e.g. `https://az-eastus-1.cognitedata.com`. |
| `published`        | `true` if end users should see the app without preview links.              |
| `deployClientId`   | OAuth client id for non-interactive deploy.                                |
| `deploySecretName` | Environment variable name holding the client secret during deploy.         |




### 3.2 Agent ID map

This mapping is **pre-configured** in the repo — you can skip this section unless you are renaming agents or changing `externalId` values for a customer deployment.

The app reads agent IDs at runtime from `app.json` via `[src/config/appAgents.ts](./src/config/appAgents.ts)`:

```json
"defaultAgentIds": {
  "dataRetrieval": "rca-data-retrieval",
  "rcaAnalysis": "rca-analysis"
}
```

Each value must match the `externalId` in the corresponding toolkit YAML under `[toolkit/modules/rca_troubleshooting/agents/](./toolkit/modules/rca_troubleshooting/agents/)`. `npm test`, `npm run build`, and `npm run deploy:agents` run `[src/config/validateAgentIds.ts](./src/config/validateAgentIds.ts)` to catch drift between `app.json` and YAML before deploy.

If you rename agents for a customer, update both places in lockstep:

1. Toolkit YAML `externalId` (`*.Agent.yaml`)
2. `app.json` → `application.defaultAgentIds`



### 3.3 Toolkit project

Edit `[toolkit/config.dev.yaml](./toolkit/config.dev.yaml)` and `[toolkit/config.prod.yaml](./toolkit/config.prod.yaml)`:

```yaml
environment:
  project: <your-cdf-project>
  selected:
    - rca_troubleshooting
```

The `project` value should match the `deployments[].project` you deploy to.

Before deploying agents, set up Toolkit auth via `toolkit/.env` (copied from `env.template`) as described in [§5.1 Toolkit authentication](#51-toolkit-authentication-manual-path).

---



## 4. Data model and TypeScript alignment

v1 assumes **Cognite Core Data Model** (`cdf_cdm`) and **process industries** views in `cdf_idm`. The app does not ship schema migrations. **Evidence gathering** is not hard-coded to those models — it is defined by the data retrieval agent (§5.4).

If the customer’s data lives in other spaces or views, do **not** start by guessing property names in `views.ts`. Discover a structured **data-model brief** from the customer project with Ask Atlas ([§4.5](#45-discover-a-data-model-brief-with-ask-atlas)), review it ([§4.6](#46-review-the-brief)), then apply it in this repo ([§4.7](#47-apply-the-brief-in-this-repo)). That path remaps the existing roles (primary asset, equipment, file, time series, notification, work order) plus related-asset **hops** (parent, children, equipment). Adding a **new** evidence tab or intake kind is a different job ([§11](#11-extending-evidence-types) / [§12](#12-extending-intake-starting-point-types)).

### 4.1 View identity (`views.ts`)

Central references in `[src/services/views.ts](./src/services/views.ts)` — space, externalId, version for every role:


| Key            | View                      | Space     | Used for |
| -------------- | ------------------------- | --------- | -------- |
| `asset`        | `CogniteAsset`            | `cdf_cdm` | Primary (intake + crawl root). Related items tagged `type: "asset"` (parent / children). |
| `equipment`    | `CogniteAsset`            | `cdf_cdm` | Valhall equipment-like children tagged `type: "equipment"`. Not the primary. |
| `file`         | `CogniteFile`             | `cdf_cdm` | Evidence files |
| `timeSeries`   | `CogniteTimeSeries`       | `cdf_cdm` | Evidence time series |
| `fileCategory` | `CogniteFileCategory`     | `cdf_cdm` | File category lookup |
| `notification` | `CogniteNotification`     | `cdf_idm` | Notifications |

The primary is **always** the `asset` view. In the default Valhall mapping, the `equipment` role uses the same `CogniteAsset` view for child nodes whose logical type is `equipment`. A retargeted tenant may map the role to a distinct equipment view.

### 4.2 Per-view display config (`cdfViews.ts`)

Search, canvas, preview, intake, and relation filters live in `[src/services/cdfViews.ts](./src/services/cdfViews.ts)` (`ASSET_VIEW`, `EQUIPMENT_VIEW`, `NOTIFICATION_VIEW`, `WORK_ORDER_VIEW`, …). Identity still comes from `VIEWS.*` in §4.1.


| Use                              | Constant            | View                       | Space     |
| -------------------------------- | ------------------- | -------------------------- | --------- |
| Primary + related `type: "asset"` | `ASSET_VIEW`       | `CogniteAsset`             | `cdf_cdm` |
| Related `type: "equipment"`       | `EQUIPMENT_VIEW`   | `CogniteAsset`             | `cdf_cdm` |
| Intake + retrieval notifications  | `NOTIFICATION_VIEW` | `CogniteNotification`     | `cdf_idm` |
| Work orders                       | `WORK_ORDER_VIEW`   | `CogniteMaintenanceOrder` | `cdf_idm` |


**If your tenant uses different spaces, externalIds, or versions**, follow §4.5–4.7 rather than editing these tables by hand. Per-view config blocks:


| Block             | On which view                         | Purpose                                                                                 |
| ----------------- | ------------------------------------- | --------------------------------------------------------------------------------------- |
| `search`          | `ASSET_VIEW`                      | Asset intake search field mapping                                                       |
| `intake`          | `NOTIFICATION_VIEW`                   | Notification problem-description date lines                                             |
| `intakeSelection` | `ASSET_VIEW`, `NOTIFICATION_VIEW`     | Unified search section title, chip label/detail/subDetail formatters, clear-button copy |
| `canvas`          | Each evidence / related view          | Industrial Canvas FDM card fields (`displayProperties`) — short, populated-only         |
| `preview`         | `ASSET_VIEW`, `EQUIPMENT_VIEW`        | Related-asset preview panel (`displayProperties`; `null` = all scalars)                 |
| `instancePreview` | `NOTIFICATION_VIEW`, `WORK_ORDER_VIEW` | Notification / work-order side panel (`priorityProperties`, title, status)            |
| `assetRelations`  | `NOTIFICATION_VIEW`, `WORK_ORDER_VIEW` | Link property + cardinality for timeline queries against the primary (and related)    |


Chip colors and icons: `[src/services/sourceRefBadgeStyles.ts](./src/services/sourceRefBadgeStyles.ts)`. Building chip text from config: `[src/services/intakeSelection.ts](./src/services/intakeSelection.ts)`. UI: `[src/components/incident/SelectionDetailBadge.tsx](./src/components/incident/SelectionDetailBadge.tsx)`.

To add a new intake starting-point type (e.g. incidents), see [README → Adding an intake starting-point type](./README.md#adding-an-intake-starting-point-type).

### 4.3 Data the app expects on instances

For useful evidence retrieval on the **default** CDM/IDM mapping, populate:

- Files and time series with `assets[]` relations to the primary asset
- Notifications with `asset` pointing at the asset
- Work orders with `assets` containing the asset ref (`containsAny` filter)
- Related assets: parent / children on the asset view; default equipment-like children use `parent` pointing at the primary. A distinct equipment view may use its own asset link.

After a retarget, use the brief’s link property and cardinality instead of these names. Empty relations still allow the workflow to proceed; tabs show explicit empty states. The related-assets bucket may be empty, asset-only, equipment-only, or mixed.

### 4.4 Industrial Canvas (optional export)

Canvas export writes to:


| Setting             | Default                         |
| ------------------- | ------------------------------- |
| Canvas schema space | `cdf_industrial_canvas`         |
| Instance space      | `IndustrialCanvasInstanceSpace` |


Constants in `[src/work_package_backend/config.ts](./src/work_package_backend/config.ts)`. Change only if your tenant uses different Industrial Canvas spaces. Leave canvas out of the Ask Atlas brief unless the tenant’s canvas spaces differ.

### 4.5 Discover a data-model brief with Ask Atlas

Use the **default Ask Atlas** agent in Fusion, in the **customer org/project** you will deploy to. Ask Atlas can `list_views` and `get_view_schema` against that project. Do **not** use `rca-data-retrieval` for discovery — that agent is locked to the Core/IDM view list in its YAML.

**Before you paste the prompt**

- Open Fusion in the target org/project.
- Open Atlas AI → **Ask Atlas** (the default agent, not the RCA agents in this repo).
- If the project uses [Locations](https://docs.cognite.com/cdf/locations), select a location whose data models **and instance spaces** include the operational data. Ask Atlas Query tools default to the location’s models and instance spaces. If views appear but every `list_instances` is empty, change location or ask an admin to widen instance-space scope (user access, not location-only). If the reply is only `cdf_cdm` Core views while the customer uses a custom maintenance model, change location or widen the agent’s data-model scope.
- Your user needs `datamodels:read` and `datamodelinstances:read` on the relevant spaces (see [§1](#1-prerequisites)).

**Paste this prompt** into Ask Atlas:

```text
You are mapping THIS CDF project’s data model onto a fixed set of roles
used by the Cognite Root Cause Analysis (RCA) Flows app.

Do not invent views. Do not add narrative outside the brief structure below.
Use the Query tool: list_views, then get_view_schema for every candidate,
then list_instances (limit 1–3) to confirm relation cardinality and instance spaces.

## Roles to fill (map at most one view per role)

- primaryAsset — **always** the asset view. Intake search + crawl root (hint: CogniteAsset).
  Never map this to CogniteEquipment or to child tags.
- equipment — view used to hydrate related items with type equipment (default hint: CogniteAsset
  children with `parent` pointing at the primary). A distinct CogniteEquipment view is optional;
  if absent, map this role to the asset view rather than inventing a separate view.
- file — documents linked to the asset (hint: CogniteFile)
- timeSeries — sensors linked to the asset (hint: CogniteTimeSeries)
- notification — maintenance notification; also an intake starting point (hint: CogniteNotification)
- workOrder — maintenance / activity on the asset (hint: CogniteMaintenanceOrder)
- fileCategory — optional file category lookup (hint: CogniteFileCategory). Do **not** prove
  with list_instances first; follow `category` (or equivalent) on sampled files, then retrieve_instances

Do **not** invent a relatedEquipment role. Related assets are hops (step 5), not a view.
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
3. Sample **anchor** roles first (primaryAsset, equipment, file, timeSeries,
   notification, maintenanceOrder): list_instances limit 3.
   - View space is not instance space. Nodes often live in a customer space even when
     the view is in cdf_cdm / cdf_idm.
   - If the first list_instances returns 0 rows, retry in every instance space already
     seen on other **anchor** roles, then with the widest instance-space scope the
     Query tool allows. Include spaces seen in relation targets, not only spaces containing returned role instances.
     Require exact retrieval through populated incoming relations before recording a lookup role as a gap.
   - Confirm the asset-link property is populated when the view has one.
   - Record distinct instance spaces from both returned instances and all populated direct-relation targets.
     A relation target can reveal a reference-data space that is not enumerable through list_instances.
   - Infer cardinality from schema, not from one lucky row. If schema says list,
     filter must be containsAny. If single, equals.
4. Discover **lookup** roles by following references, not by listing them.
   fileCategory is the main case: listing CogniteFileCategory often returns 0 because
   category nodes live in a different instance space than the view.
   - On sampled **file** instances, read direct-relation properties (CDM: `category`).
     Confirm the property with get_view_schema on the file view if the name differs.
   - retrieve_instances for those {space, externalId} refs (do not list_instances the
     category view first).
   - Use the retrieved node’s instance space in Tenant / Evidence. Map fileCategory
     to the view of those nodes.
   - Apply the same pattern to any other role whose first list_instances is empty:
     get_view_schema on already-sampled anchors, find a direct relation whose target
     matches that role, retrieve those refs. Zero rows from list_instances is not
     proof the view is unused if an anchor still points at it.
5. Related-asset hops (only if primaryAsset is mapped). These fill the related_assets
   bucket. Items may be assets or equipment — both are valid. Do not pick only one view
   and call it “related equipment”.
   - parent: property on the primaryAsset view that points at another asset (often parent).
     Output type "asset".
   - children: reverse of parent (asset-view instances whose parent = primary).
     Output type "asset".
   - equipment: in the default Valhall mapping, use the asset-view children whose `parent`
     equals the primary and output type "equipment". If a distinct equipment role is mapped,
     list equipment-view instances whose link property points at the primary.
6. If you cannot map a role after schema plus samples **and** after following refs
   from anchors, put it in Gaps. Do not guess property names.
7. Fill **Canvas properties** and **preview** fields from sampled instances, not from
   schema alone.
   - For each candidate property, count how many of the 1–3 samples have a non-empty
     value (non-null, non-blank string, non-empty list). Include it only if it is
     populated on a majority of samples (2 of 3, or 1 of 1).
   - Canvas cards are short: 4–8 properties. Prefer name, then description, then
     populated domain fields (status, type, unit, mimeType, dates). Omit fields that
     exist on the view but are empty on samples (e.g. priorityDescription always null).
   - Related-asset preview (primaryAsset and equipment only): either `all scalars`
     (app shows every scalar) or a whitelist of populated properties. Do not copy the
     canvas list blindly — the preview panel can be longer.
   - Instance preview (notification, workOrder only): ordered list of populated
     scalars plus useful relations (asset, order, equipment) even if they are refs.
   - fileCategory: canvas and both preview fields are `n/a` unless samples show
     fields worth putting on a card.

## Reference-data discovery
Do not assume that list_instances can enumerate every populated instance space. Reference-data nodes may be retrievable by exact ID even when an unrestricted or space-filtered list_instances call returns zero rows.

For lookup roles such as fileCategory, inspect the schema of the referencing operational view first. For example, inspect the file view’s category relation and record its target view.
List 1–3 instances of the referencing view with an exists filter on the relation property.
Collect the {space, externalId} values found in populated relations, then call retrieve_instances for those exact node IDs using the target view.

Treat successful exact retrieval as evidence that the lookup role is populated, even if list_instances and search_instances return zero rows.

Add every instance space discovered inside direct-relation values to the set of spaces to investigate. Instance spaces must be discovered from both returned nodes and relation targets.

Before putting a lookup role in Gaps, try all of:
* unrestricted list_instances;
* listing in every known node and relation-target space;
* listing referencing instances where the relation exists;
* exact retrieval of the referenced nodes.

Do not confuse inclusion in a data model with ownership by that data model’s schema space. A data model may include a Core view whose coordinates remain in cdf_cdm.
Use the actual view coordinates returned by list_views; do not derive a view version from the containing data model’s version.

## Output

Reply using the headings and bullet lists below only. Do not wrap the reply in a code fence.
Do not use markdown tables. Use `n/a` when a field does not apply.
Use `high`, `medium`, or `low` for Confidence on each mapped role.
Put unmapped roles under Gaps only — do not invent a Role section for them.
primaryAsset: omit Link property / Cardinality / Filter (or set all to `n/a`). Parent relation applies only to primaryAsset.
equipment: Link property is the relation to the primary asset (often asset). Do not omit it when the role is mapped.

# RCA data-model brief

## Tenant

- Instance spaces (nodes):
- Schema spaces (views):

## Role: `<role>`

Repeat this block for each mapped role (primaryAsset, equipment, file, timeSeries,
notification, workOrder, fileCategory — only roles you mapped).

- Confidence:
- View space:
- View externalId:
- View version:
- Data model space:
- Data model externalId:
- Data model version:
- Link property: (omit or `n/a` on primaryAsset)
- Link cardinality: single | list
- Link filter: equals | containsAny
- Parent relation property: (primaryAsset only; else `n/a`)
- Parent cardinality: (primaryAsset only; else `n/a`)
- Display name properties:
- Description property:
- Search properties: (primaryAsset and notification only; else `n/a`)
- Title property: (notification and workOrder only; else `n/a`)
- Status property:
- Date properties: (notification intake; else `n/a`)
- Date label: (notification intake; else `n/a`)
- Sort property:
- Sort direction:
- Canvas properties: (populated on majority of samples only; 4–8 fields)
- Related-asset preview properties: (primaryAsset and equipment only; `all scalars` or a list; else `n/a`)
- Instance preview priority properties: (notification and workOrder only; else `n/a`)
- Evidence: view + property + one sample instance externalId you inspected
- Notes:

## Gaps

For each unmapped role, one bullet:

- `<role>` — candidate views: …; reason: …

(Omit the Gaps section if every role is mapped.)

If several views could fill a role, set Confidence to low, list them in Notes,
and pick one only if samples clearly show it is the populated operational view.
```



**If the reply is not usable**

- Markdown tables instead of bullets: `Re-output as the RCA data-model brief bullet lists. Keep Gaps. Do not add roles.`
- Only Core CDM: `list_views again. Include non-cdf_cdm models in this location. We need maintenance notifications and work orders if they exist.`
- Missing Evidence or instance spaces: `For each mapped role, list_instances limit 3 and fill Evidence plus Tenant instance spaces from those rows.`
- View found but 0 instances / Gaps because “empty”: `Do not list_instances the empty view again as the first step. From sampled CogniteFile (or other populated anchors), read the category (or matching) direct relation and retrieve_instances those refs. Put the retrieved instance space in Tenant and Evidence.`
- Canvas properties look like a schema dump (many empty fields): `Re-sample 1–3 instances per role. Keep a property in Canvas properties only if it is non-empty on a majority of those samples. Fill Related-asset preview and Instance preview as separate fields; do not copy the canvas list.`

Copy the brief. Do not apply it until you have reviewed it (§4.6).

### 4.6 Review the brief

Ask Atlas is a schema crawler, not a plant SME. Reject or fix the bullet brief before touching code:


| Check | Fail if |
| --- | --- |
| Every mapped role has Evidence with a real sample instance `externalId` | Role is name-matched only |
| `primaryAsset` is the asset view (intake + crawl root) | Mapped to CogniteEquipment or child tags |
| `equipment` uses the configured equipment role view | The default asset-child mapping is incorrectly treated as a distinct CogniteEquipment view |
| Related-asset hops: parent/children on the asset view; equipment hop only if `equipment` is mapped | A single “related equipment” view standing in for the whole related_assets bucket |
| Link cardinality / filter match the schema (list → `containsAny`, single → `equals`) | `assets` + `equals`, or `asset` + `containsAny` |
| Tenant instance spaces are where **nodes** live | Only schema spaces such as `cdf_cdm` / `cdf_idm` |
| Notification and work order are different roles | Same view used twice |
| Unmapped roles appear only under Gaps, with candidate views | Invented property names (including a `relatedEquipment` role) |
| Gaps reason is “no instances” or “empty view” | Did not follow refs from a populated anchor (e.g. file → `category` → fileCategory) |
| Canvas properties include fields never set on the Evidence samples | Schema copied onto the card |


If a role is under Gaps (for example no equipment view, or work orders exist only as files), leave that slot on defaults or empty — do not invent a mapping. An unmapped `equipment` role is valid: related assets may still be parent/children. Grant the brief’s instance spaces in Access Management (update the space list in [§1](#1-prerequisites)).

### 4.7 Apply the brief in this repo

Open this repository in Cursor (or another coding agent) and paste the **reviewed** brief with the prompt below. The job is to remap existing roles, not to add evidence types.

```text
Retarget this RCA app from default CDM/IDM views to the data-model brief below.

Constraints:
- Remap existing roles only. Do not add evidence types or intake kinds.
- Keep JSON agent output keys: files, time_series, notifications, work_orders, related_assets.
- related_assets[].type is "asset" or "equipment". Both may appear in the same payload.
- primaryAsset → VIEWS.asset / ASSET_VIEW. Never point VIEWS.asset at the equipment view.
- equipment (if mapped) → VIEWS.equipment / EQUIPMENT_VIEW. For the default Valhall mapping,
   this is the CogniteAsset view with a logical `equipment` type. If Gaps, leave the equipment slot.
- Related-asset hops (parent, children, equipment) live in the data-retrieval agent instructions,
  not as a view role. Update those hops from the brief. Do not collapse them into one view.
- Use equals vs containsAny exactly as the brief’s cardinality says.
- Edit toolkit agent YAML only (`toolkit/modules/rca_troubleshooting/agents/`).
- Update SETUP-INSTRUCTIONS.md §1 with the brief’s instance spaces (where nodes live)
  and schema spaces (where views live). Do not treat cdf_cdm / cdf_idm as instance spaces.

Files to change (and keep in sync):
1. src/services/views.ts — space, externalId, version per VIEWS key
   (primaryAsset → asset; equipment → equipment; file → file; timeSeries → timeSeries;
   fileCategory → fileCategory; notification → notification; workOrder → workOrder)
2. src/services/cdfViews.ts — match blocks to the view that actually has them:
   - ASSET_VIEW: search, intakeSelection, canvas, preview
   - EQUIPMENT_VIEW: canvas, preview (no search / intake / assetRelations)
   - NOTIFICATION_VIEW: canvas, instancePreview, intake, intakeSelection, assetRelations
   - WORK_ORDER_VIEW: canvas, instancePreview, assetRelations
   - FILE_VIEW, TIMESERIES_VIEW, FILE_CATEGORY_VIEW: canvas
   canvas.displayProperties from Canvas properties; preview.displayProperties from
   Related-asset preview (`all scalars` → null);
   instancePreview.priorityProperties from Instance preview.
   Do not copy empty canvas fields into preview.
3. toolkit/modules/rca_troubleshooting/agents/rca-data-retrieval.Agent.yaml
   — related-assets hops (parent / children / equipment), example filters,
   Query tool dataModels + viewExternalIds
4. toolkit/modules/rca_troubleshooting/agents/rca-analysis.Agent.yaml
   — Query tool viewExternalIds if asset/equipment/file/activity/notification views changed
5. src/work_package_backend/config.ts — only if file/time-series relation property names change
6. SETUP-INSTRUCTIONS.md §1 — instance-space list in the space-scoped paragraph and the
   datamodelinstances:read row; schema spaces on datamodels:read

After edits: npx vitest run --silent --reporter=dot
Then npm run deploy:agents

Filled brief:
<paste reviewed brief>
```

Changing only `views.ts` is not enough: intake would hit the new view while the data-retrieval agent still crawls CogniteNotification. After the agent applies the brief:

1. Run tests and lint on the files it changed.
2. Redeploy agents: `npm run deploy:agents`.
3. Smoke-test one investigation against a representative asset ([§10](#10-verification-checklist-new-project)). If a tab is empty but data exists, the usual cause is wrong cardinality in the agent filters or missing `datamodelinstances:read` on an instance space.

Chip colors/icons stay in `[src/services/sourceRefBadgeStyles.ts](./src/services/sourceRefBadgeStyles.ts)` unless you add a new intake kind (§12).

---



## 5. Deploy CDF agents

Agents are defined as YAML under `[toolkit/modules/rca_troubleshooting/agents/](./toolkit/modules/rca_troubleshooting/agents/)`:


| External ID          | File                            | Role                              |
| -------------------- | ------------------------------- | --------------------------------- |
| `rca-data-retrieval` | `rca-data-retrieval.Agent.yaml` | Query-only evidence gathering     |
| `rca-analysis`       | `rca-analysis.Agent.yaml`       | Draft RCA (cause-map walk is an app client tool, not YAML) |


Use **either** the manual Toolkit steps (§5.1–5.2) **or** the repo script (§5.3) — not both.

### 5.1 Toolkit authentication (manual path)

From `toolkit/`:

```bash
cd toolkit
cp env.template .env   # edit placeholders; or: cdf auth init
cdf auth verify
```

Auth uses `toolkit/.env`, not the YAML config files. See [Toolkit auth](https://docs.cognite.com/cdf/deploy/cdf_toolkit/guides/auth).

### 5.2 Build and deploy agents (manual path)

```bash
cdf build --config-yaml=config.dev.yaml
cdf deploy
```

Use `config.prod.yaml` for production. `--config-yaml` applies to **build** only; deploy reads from `build/`.

Optional dry-run: `cdf deploy --dry-run`.

### 5.3 From repo root (alternative to §5.1–5.2)

Runs the same Toolkit build and deploy via `scripts/deploy-agents.mjs` (handles `toolkit/.env` auth the same way as the manual path):

```bash
npm run deploy:agents
```

The app **blocks the workflow** until both agents exist in the project. On first open, if agents are missing, you will see an error with retry.

### 5.4 Customize the data retrieval agent

The **Data Retrieval** step in the app is driven entirely by the `rca-data-retrieval` agent. The app sends the primary asset and problem description; the agent decides what to query and returns instance refs bucketed by type (files, time series, notifications, work orders, related assets). The UI then enriches and displays those results — it does not run its own evidence queries.

Out of the box, `[rca-data-retrieval.Agent.yaml](./toolkit/modules/rca_troubleshooting/agents/rca-data-retrieval.Agent.yaml)` is scoped to **CDM** (`cdf_cdm`) and **IDM** (`cdf_idm`) views. That matches the defaults in `views.ts` and `cdfViews.ts`.

**Expect to edit this agent** when the customer uses anything other than standard CDM/IDM. Prefer the Ask Atlas brief ([§4.5](#45-discover-a-data-model-brief-with-ask-atlas)–[§4.7](#47-apply-the-brief-in-this-repo)) so view IDs, relation cardinality, and Query-tool `dataModels` stay aligned. If you already have a reviewed brief, do not retune filters by hand first.

Tune `instructions`, Query-tool `dataModels` / `viewExternalIds`, and example filters only for leftover retrieval quality issues after the brief is applied. Then redeploy agents (`npm run deploy:agents`).

If the agent has trouble retrieving any kind of evidence that you believe is present in the data, examine the instructions for how to retrieve that specific kind of data and update them.  Be sure to redeploy the agents after any changes to the agent yaml file.

To add a new evidence tab in the UI as well, follow §11 (registry + agent YAML). For remapping existing views/spaces, use §4.5–4.7 — retrieval quality still depends on the agent YAML.

---



## 6. Deploy the Flows app

Deployment has two parts: **CDF agents** (Toolkit) and the **Flows app** (Dune CLI). The unified script runs both in order.

### 6.1 Commands


| Command                  | What it does                                               |
| ------------------------ | ---------------------------------------------------------- |
| `npm run deploy`         | Full stack: agents → test → build → interactive app deploy |
| `npm run deploy:agents`  | Toolkit agents only                                        |
| `npm run deploy:app`     | App only (test → build → deploy)                           |
| `npm run deploy:ci`      | Full stack, non-interactive (env-var auth)                 |
| `npm run deploy:flows`   | Interactive app deploy only (skip agents)                  |
| `npm run deploy-preview` | Interactive deploy without forcing published               |


**Options** (pass to `node scripts/deploy-all.mjs`):

```bash
node scripts/deploy-all.mjs --env prod
node scripts/deploy-all.mjs --agents-only
node scripts/deploy-all.mjs --app-only --skip-tests
node scripts/deploy-all.mjs --dry-run
node scripts/deploy-all.mjs -d atlas-demo   # pick deployment by project name
```



### 6.2 CI / non-interactive deploy

1. Set the client secret in the environment variable named in `deploySecretName` (from `app.json`).
2. Ensure `deployClientId` resolves to the correct OAuth client id.
3. Run:
  ```bash
   npm run deploy:ci
  ```

The included `[.github/workflows/ci.yml](./.github/workflows/ci.yml)` runs lint, tests, and build on `main` but does **not** deploy automatically.

### 6.3 Manual app deploy

```bash
npm test && npm run build
npx @cognite/cli@latest apps deploy --interactive --skip-build \
  --org <org> --project <project> --base-url https://<cluster>.cognitedata.com
```

---



## 7. Branding and copy (customer deployments)


| File                                                                             | Purpose                                       |
| -------------------------------------------------------------------------------- | --------------------------------------------- |
| `[src/config/branding.ts](./src/config/branding.ts)`                             | App name, tagline, landing copy, logo imports |
| `[src/assets/branding/](./src/assets/branding/)`                                 | Logo assets                                   |
| `[src/components/layout/Navigation.tsx](./src/components/layout/Navigation.tsx)` | Header logo size (Tailwind on `<img>`)        |


Replace logo files, import them in `branding.ts`, and set `logo.light` / `logo.dark`.

---



## 8. CDF capabilities checklist

Use the permissions table in [§1 Prerequisites](#1-prerequisites) when working with your Cognite admin.

Quick verification by role:


| Role                     | Minimum checks                                                                                                                       |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------ |
| **End user**             | Can open the app, run both agents through a full investigation, preview files and time series, and (if needed) export a canvas       |
| **Developer / pipeline** | Can `cdf auth verify`, `npm run deploy:agents`, and `npm run deploy:flows` (or `deploy:ci`) against the target `app.json` deployment |


If agent chat returns 403/404, confirm `agents:read` + `agents:run` on `rca-data-retrieval` and `rca-analysis`. If evidence tabs are empty but data exists in CDF, widen `datamodelinstances:read` instance-space scope.

---



## 9. How to use the application (end user)

Typical investigation flow:

1. **Open the app** from Cognite Fusion in the correct project.
2. **New Investigation** — Search for an asset or notification; enter or confirm the problem description; start the investigation.
3. **Equipment Overview** — Review asset properties and ISO 14224 reference panels; **Start data retrieval**.
4. **Data Retrieval** — Wait for the agent to gather evidence; preview and curate items; **Continue to RCA analysis**.
5. **RCA Analysis** — Review the AI draft and cause-map sidebar; **Export & share RCA**.
6. **Report Export** — Preview the report; **Download PDF** (browser print) or **Create Industrial Canvas**.

Use the workflow bar to revisit completed steps within the same browser session. Reloading the page returns to landing (no persistence in v1).

---



## 10. Verification checklist (new project)

- [ ] `app.json` — `org`, `project`, `baseUrl`, `externalId`, `versionTag`, deploy credentials
- [ ] `toolkit/config.<env>.yaml` — `project` matches deployment target
- [ ] `toolkit/.env` — authenticated (`cdf auth verify`)
- [ ] Agents deployed — `rca-data-retrieval` and `rca-analysis` visible in CDF AI agents
- [ ] If not default CDM/IDM: Ask Atlas brief captured (§4.5), reviewed (§4.6), applied in repo + agents redeployed (§4.7)
- [ ] Assets exist with linked files, time series, notifications, or work orders (for meaningful evidence) — using the relation properties from the brief when retargeted
- [ ] `datamodelinstances:read` includes every space in the brief’s `instance_spaces`
- [ ] `npm install` && `npm run build` succeed
- [ ] `npm run deploy` (or your CI job) registers the app in Fusion
- [ ] In Fusion: open app → **New Investigation** → complete data retrieval → confirm agents respond
- [ ] Data retrieval returns useful evidence for a representative asset (if empty, re-check the brief’s cardinality and instance spaces, then §5.4)
- [ ] (Optional) Canvas export — confirm write access to `IndustrialCanvasInstanceSpace`

---



## 11. Extending evidence types

To add a new evidence bucket (e.g. another CDF view):

1. Follow the registry checklist in `[specs/004-data-retrieval/spec.md` → Registry](./specs/004-data-retrieval/spec.md#registry).
2. Update `[toolkit/modules/rca_troubleshooting/agents/rca-data-retrieval.Agent.yaml](./toolkit/modules/rca_troubleshooting/agents/rca-data-retrieval.Agent.yaml)`.
3. Redeploy agents: `npm run deploy:agents`.

See also [README → Adding an evidence type](./README.md#adding-an-evidence-type).

---



## 12. Extending intake starting-point types

To add a new intake selectable (e.g. impact incidents alongside assets and notifications):

1. Follow [README → Adding an intake starting-point type](./README.md#adding-an-intake-starting-point-type).
2. Update `[specs/002-asset-intake/spec.md](./specs/002-asset-intake/spec.md)` if user-visible intake behavior changes.

No agent redeploy is required unless the new type also becomes an evidence bucket (see §11).

---



## 13. Where to look in code


| Concern                                           | Location                                                                                                                                                               |
| ------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Deployment metadata                               | `[app.json](./app.json)`                                                                                                                                               |
| Agent runtime IDs                                 | `[src/config/appAgents.ts](./src/config/appAgents.ts)` (reads `app.json`; validated against toolkit YAML by `[validateAgentIds.ts](./src/config/validateAgentIds.ts)`) |
| View identity (space / externalId / version)      | `[src/services/views.ts](./src/services/views.ts)`                                                                                                                     |
| Per-view search, preview, canvas, intake config   | `[src/services/cdfViews.ts](./src/services/cdfViews.ts)`                                                                                                               |
| Intake chip display builder                       | `[src/services/intakeSelection.ts](./src/services/intakeSelection.ts)`                                                                                                 |
| Chip/badge colors and icons                       | `[src/services/sourceRefBadgeStyles.ts](./src/services/sourceRefBadgeStyles.ts)`                                                                                       |
| Intake chip UI                                    | `[src/components/incident/SelectionDetailBadge.tsx](./src/components/incident/SelectionDetailBadge.tsx)`                                                               |
| Evidence registry                                 | `[src/services/dataRetrievalTypes.ts](./src/services/dataRetrievalTypes.ts)`                                                                                           |
| Agent availability gate                           | `[src/services/agent/agentAvailabilityService.ts](./src/services/agent/agentAvailabilityService.ts)`                                                                   |
| Data retrieval orchestration                      | `[src/services/evidenceRetrievalAgent.ts](./src/services/evidenceRetrievalAgent.ts)`                                                                                   |
| RCA prompt + chat loop                            | `[src/services/rcaAnalysisAgent.ts](./src/services/rcaAnalysisAgent.ts)`, `[src/services/agent/agentChat.ts](./src/services/agent/agentChat.ts)`                       |
| Canvas export                                     | `[src/services/populateRcaCanvas.ts](./src/services/populateRcaCanvas.ts)`, `[src/hooks/useRcaCanvasExportViewModel.ts](./src/hooks/useRcaCanvasExportViewModel.ts)`   |
| Ask Atlas data-model brief                        | [§4.5](#45-discover-a-data-model-brief-with-ask-atlas)–[§4.7](#47-apply-the-brief-in-this-repo)                                                                        |
| Agent YAML                                        | `[toolkit/modules/rca_troubleshooting/agents/](./toolkit/modules/rca_troubleshooting/agents/)`                                                                          |
| Unified deploy scripts                            | `[scripts/deploy-all.mjs](./scripts/deploy-all.mjs)`                                                                                                                   |
| Feature behavior specs                            | `[specs/](./specs/)`                                                                                                                                                   |


For problems after deploy, see troubleshooting notes in [README.md](./README.md) and [Flows running locally](https://docs.cognite.com/cdf/flows/guides/running-locally).