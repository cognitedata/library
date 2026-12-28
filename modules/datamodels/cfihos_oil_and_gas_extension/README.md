# Oil and Gas Domain Model — CFIHOS Extension (Enterprise)

A tag-centric **enterprise** data model for oil and gas operations that merges data from AVEVA, SAP, OPC UA, and PI into a single queryable structure. Built on the CFIHOS 2.0 standard and deployed as a Cognite Toolkit module extending the Cognite Data Model (CDM) and Industry Data Model (IDM).

> **Companion search solution module:** [`cfihos_oil_and_gas_extension_search`](../cfihos_oil_and_gas_extension_search/README.md) provides a search-optimized solution model that **maps to** the enterprise containers defined here without `implements:`-ing the enterprise views. The two modules version independently and live in separate spaces (`dm_dom_oil_and_gas` vs. `dm_sol_oil_and_gas_search`), and the search views carry a `Search` prefix (`SearchTag`, `SearchEquipment`, `SearchWorkOrder`) so they are never confused with the enterprise views. For the layering rationale, see `references/cdf-enterprise-vs-solution.md` in the `cdf-data-modeling` skill of the [cognite-ai-tooling-marketplace](https://github.com/cognitedata/cognite-ai-tooling-marketplace).

The model favors **simplicity and denormalization** over strict normalization. Rather than forcing users to join across many small tables, related properties are flattened into fewer, wider views. Time series data from PI and OPC UA is merged into a single `TimeSeriesData` view with prefixed properties (`pi*`, `opcua*`, e.g. `piTag`, `opcuaDataType`), and document data that would normally span document, revision, and file entities is flattened into a single `Files` view. This makes the data immediately accessible to AI tools, search engines, dashboards, and developers — a single query returns everything you need about an entity without complex joins.

## What this model provides

- A unified **Tag** as the single `CogniteAsset` implementation — the central hub connecting equipment, work orders, time series, files, and functional locations
- **17 CFIHOS equipment class views** (Compressor, Valve, Pump, HeatExchanger, etc.) linked to tags via polymorphic direct relations
- **Work management** views (WorkOrder, WorkOrderOperation, Notification) extending IDM types (`CogniteMaintenanceOrder`, `CogniteOperation`, `CogniteNotification`)
- **Denormalized time series** (`TimeSeriesData`) combining PI and OPC UA properties into one searchable view, with explicit `stateSet` and `equipment` relations
- **Document management** (`Files`) extending `CogniteFile` with document metadata
- **Functional locations** and **maintenance/integrity** data from SAP
- **Failure modes** linked to tags and notifications per ISO 14224
- **Connection transformations** that populate key direct relations (`Tag -> FunctionalLocationProperties`, `Tag -> CommonLCIProperties`, `Tag -> classSpecific`, `Notification -> FailureMode`)
- **Dependency-aware workflow orchestration** so relation updates run after source and target nodes exist
- **Unified JSON access on Tag**: CFIHOS class-specific properties and LCI context are available through `Tag.additionalProperties` for one-shot retrieval
- **Alarm records** exposed through the `AlarmRecord` record view, with a direct relation to `Tag`

## Architecture

![CFIHOS oil and gas data model views and relations](data_model_views.svg)

The figure shows the 29 enterprise views, grouped by purpose: the views over the `Tag` node (orange), the 17 CFIHOS equipment classes (teal), SAP work management (violet) and the views that implement a CDM core type (blue). Arrows point from the view that holds the direct relation to its target. A solid arrow means the target also declares a reverse relation in the enterprise model. A dashed arrow means it does not.

Use the architecture figure as a quick orientation:
- `Tag` is the central asset node and the single `CogniteAsset` implementer in the enterprise model.
- Equipment-class, work-management, and context views connect to `Tag` through direct relations.
- `Tag` overrides five reverse relations inherited from `CogniteAsset`: `children` through `Tag.parent`, `files` through `Files.assets`, `equipment` through `Equipment.asset`, `timeSeries` through `TimeSeriesData.assets`, and `activities` through `WorkOrder.assets`.
- Use `SearchTag` for additional navigation to notifications, failure modes, work order operations, and orders that reference the tag as their primary asset.

### Why the model is split into enterprise + search

The model is delivered as **two modules** that version independently:

| Module | Space | Role |
|--------|-------|------|
| `cfihos_oil_and_gas_extension` (this one) | `dm_dom_oil_and_gas` | Owns containers, indexes, and the canonical CDM/IDM-implementing views. Treated as the durable contract. |
| `cfihos_oil_and_gas_extension_search` | `dm_sol_oil_and_gas_search` | Maps to the enterprise containers via `container:` + `containerPropertyIdentifier:`. Hosts solution-shaped reverse relations. Free to bump versions independently. |

Reasons for the split (per `cdf-enterprise-vs-solution.md`):

1. **Containers are the durable contract.** Solution views map to enterprise *containers* rather than `implements:`-ing enterprise *views*, so the search model can re-shape and re-version without forcing enterprise consumers to migrate.
2. **Reverse relations stay within their model.** Both `source` and `through.source` reference the view that holds the forward property. For example, `Tag.activities` follows `WorkOrder.assets`, while `SearchTag.workOrders` follows `SearchWorkOrder.assets`.
3. **Single `CogniteAsset` per data model.** Each data model that needs asset semantics defines its own single `CogniteAsset` implementer. This module's `Tag` is the enterprise one; the search module exposes asset-hierarchy properties (`parent`, `root`, `path`, `children`) on its `SearchTag` view, self-referencing within the search space, without `implements: CogniteAsset` on the search side.
4. **Search views carry a `Search` prefix.** The search model names its views `SearchTag`, `SearchEquipment`, `SearchWorkOrder` and so on, so a consumer can always tell which model a view belongs to.
5. **Independent lifecycles.** `dm_enterprise_version` (enterprise) and `dm_search_version` (search) bump separately so a search-side change never forces an enterprise version bump, and vice versa.
6. **No reverse relations between domains.** The enterprise model is one domain today, so the reverse relations between its views (such as `WorkOrder.operations`, `WorkOrder.notifications` and `Equipment.timeSeries`) stay. If you split the enterprise model into several domains (for example asset, maintenance and time series), remove the reverse relations that cross from one domain to another: each domain must be able to change and deploy on its own, and a reverse relation to another domain's view ties the two together. Within one domain reverse relations may stay, but they are not needed — apps and consumers navigate through the search model, which has the full set (such as `SearchTag.workOrders`).

### CDM extensions (cdf_cdm)

| View | Extends | Purpose |
|------|---------|---------|
| Tag | CogniteAsset | Central asset node — the single CogniteAsset implementation |
| Equipment | CogniteEquipment | Physical equipment with class, type, model, and standard references |
| Files | CogniteFile | Document metadata with revision tracking and workflow status |
| TimeSeriesData | CogniteTimeSeries | Denormalized PI + OPC UA time series properties |
| FailureMode | CogniteDescribable | ISO 14224 failure modes linked to equipment and notifications |
| CommonLCIProperties | CogniteDescribable | Common lifecycle information shared across tags |

### IDM extensions (cdf_idm)

| View | Extends | Purpose |
|------|---------|---------|
| WorkOrder | CogniteMaintenanceOrder | SAP work orders with scheduling, status, and planner group details |
| WorkOrderOperation | CogniteOperation | Individual operations within work orders |
| Notification | CogniteNotification | Maintenance notifications with failure analysis properties |

### Domain-specific views (no CDM/IDM base)

| View | Purpose |
|------|---------|
| FunctionalLocationProperties | SAP functional location hierarchy with criticality and discipline |
| MaintenanceAndIntegrity | Maintenance and integrity properties linked to tags |
| 17 CFIHOS equipment class views | Class-specific properties per CFIHOS 2.0 taxonomy |

### Alarm record view

Query OPC UA alarm events through the `AlarmRecord` view using the Records API. It maps all 40 properties
of the `AlarmRecord` container, including `tag` → `Tag`. The view belongs to a stream, not `OilAndGas_DOM`.

The module creates `alarm_stream_external_id` (default `opcua_all_alarm_record`) using `alarm_stream_template`
(default `BasicArchive`, for immutable events). Set these before the first deployment. A deployed view version
cannot switch streams. If you already ingest alarms, a new stream will not contain your existing records.

Toolkit checks `streamsAcl` READ, CREATE and DELETE for stream deployment. Reserve these permissions for
the deployment administrator. Record writers (the `dom_producer` group) get `streamsAcl` READ and `streamRecordsAcl` READ, WRITE in the
instance space. Readers need `streamRecordsAcl` READ in the record space and `dataModelsAcl` READ in the
schema space.

## Key design decisions

### Denormalization over joins

PI and OPC UA properties are merged into `TimeSeriesData` with `pi` and `opcua` prefixes (`piPointType`, `opcuaDataType`) rather than requiring joins through separate PI and OPCUA views. This means a single query on `TimeSeriesData` returns source tag, point type, data type, engineering units — everything needed to understand a time series without additional lookups.

### Single CogniteAsset

Only `Tag` implements `CogniteAsset`. This avoids UI navigation conflicts in CDF applications (IndustryCanvas, Asset Explorer) that expect one asset hierarchy. Equipment, functional locations, and other entities link to tags via direct relations.

> **Naming note — `labels` vs `tags` on the CFIHOS `Tag` view:** Because the CogniteAsset view in this model is itself named `Tag`, the inherited `tags` property from `CogniteDescribable` (text-based labels) creates a naming conflict specifically on that view. The `Tag` view exposes this property as `labels` to avoid confusion there. When working with the CFIHOS `Tag` view specifically, prefer `labels` over `tags` to avoid ambiguity with the view name or its direct relations.
>
> This is scoped to the `Tag` view only — it is not a repo-wide convention. Other modules (e.g. contextualization's file-annotation and entity-matching pipelines) use the real `CogniteDescribable.tags` property directly for their own operational flags (`DetectInDiagrams`, `AnnotationInProcess`, etc.), which is required by Core CDM and unrelated to this naming conflict.

### Polymorphic equipment classes

The `classSpecificProperties` direct relation on Tag intentionally omits a `source` view — it can point to any of the 17 CFIHOS equipment class views (Pump, Valve, Compressor, etc.). This allows a single tag to reference its class-specific properties without hardcoding the target type.

The corresponding `Tag.classSpecific` relation is populated by a dedicated connection transformation that matches `Tag.externalId` to the class-specific node external IDs across the equipment class views.

### Flattened document model

The `Files` view combines what would traditionally be three separate entities — document, document revision, and revision file — into a single denormalized view. Instead of querying across Document -> DocumentRevision -> RevisionFile to find a document's status, discipline, issue date, and revision info, everything is accessible in one flat structure. This eliminates multi-hop joins for document search and makes the full document context available to AI in a single query.

### Merged Equipment and EquipmentType

The default IDM defines `CogniteEquipment` and `CogniteEquipmentType` as separate entities linked by a direct relation. In this model, the EquipmentType properties (`code`, `equipmentClass`, `standard`, `standardReference`) are denormalized directly into the `Equipment` container and view. This means equipment class, type, and standard information is available in a single query without joining through the EquipmentType relationship. The inherited `equipmentType` relation from `CogniteEquipment` still exists (it comes from the CDM) but is not actively used — all type information lives directly on the equipment node.

### AI readiness and build rules

All views and view properties carry human-readable `name` fields so the data-modeling checks in the built-in `cdf build` rules pass (see [the `[rules]` section and insight codes](https://docs.cognite.com/cdf/deploy/cdf_toolkit/api/cdf_toml#the-rules-section)). CDM-inherited properties (`name`, `description`, `tags`, `aliases`, and the CogniteSourceable/CogniteSchedulable families) are explicitly defined in each view rather than left as implicit inherits — this gives every property a display name and description that AI tools, search engines, and the CDF UI can surface.

Work-management connection logic is also resilient to sparse source data: `WorkOrderOperation.mainAsset/assets` are backfilled from `maintenanceOrder -> WorkOrder.mainAsset` when operation-level asset references are missing. This improves coverage for `SearchTag.workOrderOperations`, which follows `SearchWorkOrderOperation.mainAsset`.

### additionalProperties as overflow

Every container includes an `additionalProperties` (JSON) field for properties that exceed the 100-property container limit or are rarely queried. This keeps the core schema lean while preserving access to all source data.

## Working with the module

![Data Model Development Workflow](dm-workflow.png)

The workflow figure shows the recommended delivery loop end-to-end:
- start from the library/HUB baseline and local toolkit setup
- adapt with rules/skills in Cursor
- build and deploy with Toolkit
- verify with Toolkit in the target CDF project

The module follows a four-stage workflow from discovery through production verification:

### 1. Discovery & Setup

Find this module on [GitHub](https://github.com/cognitedata/library) or the [Cognite Hub Deployment Packs Library](https://hub.cognite.com). Download from HUB or Clone the repository from GitHub and set up a local Cognite Toolkit development environment with the required dependencies.

### 2. AI-Assisted Development

Use Cursor with the data modeling rules and skills (`.cursor/rules/cdf-*.mdc`, `.cursor/skills/`) to adapt the model to your project's needs. The AI assistant understands CDM/IDM conventions, index best practices, direct relation patterns, and CFIHOS structure — use it to add views, modify properties, or extend equipment classes. The included CFIHOS code generator (`cfihos_model_config/`) can scaffold new equipment class containers and views from the standard.

### 3. Build & Deploy

Build and deploy with Cognite Toolkit (`cdf build && cdf deploy`). Before deploying, validate the model locally with Toolkit's dry-run (`cdf deploy --dry-run`).

### 4. Project & Verification

After deployment to the CDF project, use Toolkit to verify resource state matches the YAML definitions. Iterate as needed — the workflow loops back through AI-assisted development for any fixes.

## Module structure

```
cfihos_oil_and_gas_extension/
├── default.config.yaml          # Module variables (space, version, dataset, auth)
├── module.toml                  # Toolkit module metadata
├── data_modeling/
│   ├── containers/              # Container definitions (properties, indexes, constraints)
│   ├── views/                   # View definitions (implements, properties, relations)
│   ├── enterprise.DataModel.yaml  # Enterprise data model (OilAndGas_DOM)
│   ├── enterprise.Space.yaml    # Schema space
│   └── instance.Space.yaml      # Instance space
├── data_sets/                   # Dataset configuration
├── streams/                     # Alarm record stream
├── auth/                        # Persona groups (admin, dom_producer, ingestion, operator)
├── locations/                   # Location filter (loc_oil_and_gas_all)
└── cfihos_model_config/         # CFIHOS code generator (see below)
```

## Generating CFIHOS containers and views

The `cfihos_model_config/` directory contains a Python tool that generates container and view YAML files from the CFIHOS standard. Use this to create your own CFIHOS equipment class definitions. Python dependencies are managed with [uv](https://docs.astral.sh/uv/) — see [cfihos_model_config/README.md](cfihos_model_config/README.md).

> **Note:** on a **Foundation** project, `common/cdf_project_foundation`'s setup wizard deletes
> `cfihos_model_config/` and this module's diagram images — a deployment needs the generated
> YAML, not the generator. Two consequences: the diagrams embedded in this README stop
> rendering, and `cfihos_model_config/` is a `uv` workspace member (`pyproject.toml`), so in a
> clone of the library repo `uv sync` fails until it is restored. Run the generator before the
> wizard, or from a fresh copy of this module. A CFIHOS **Demo** project (`dp:quickstart`)
> keeps both.

### How it works

1. Parse CFIHOS tag class data from Excel into JSON using the `src/cfihos.ipynb` notebook (supports CFIHOS 1.5.1 and 2.0)
2. Configure which tag classes to include in `src/config.yaml` using name-based filters
3. Run `uv run python src/main.py` (from `cfihos_model_config/`, after `uv sync` at repo root) to generate Toolkit-compatible YAML files in a `toolkit-output/` folder
4. Copy the generated files into your module's `data_modeling/containers/` and `data_modeling/views/` directories

### Configuration

The `src/config.yaml` controls which CFIHOS classes are generated:

```yaml
cfihos:
  include: true
  source_input: "CFIHOS/cfihos_classes.json"
  implements:
    - space: cdf_cdm
      external_id: CogniteDescribable
      version: v1
  filter:
    include:
      name:
        - compressor
        - valve
        - pump
        # Add more class names as needed
```

### Customization options

- **Friendly names vs CFIHOS codes**: Container properties default to CFIHOS codes (e.g., `CFIHOS_40000479`), view properties use friendly names (e.g., `valveType`). Configurable in `view.py` and `container.py`.
- **Property trimming**: Many CFIHOS classes have hundreds of properties. The tool supports filtering by property presence/importance if a class library is integrated. The 100-property container limit applies — overflow goes to `additionalProperties`.
- **Property propagation**: Properties from child tag classes are propagated upward to parents during generation, excluding properties unique to sub-hierarchies that already have their own views.

### Testing with synthetic data

This module ships **no synthetic data of its own** — it defines the data model only. Pair it
with these modules to ingest CFIHOS-shaped sample data and exercise the diagram-annotation
pipeline:

```
modules
├── common
│   └── cdf_ingestion             # orchestrates all transformations below as one workflow
└── sourcesystem
    ├── cdf_pi_data_dump          # time series — referenced by the default workflow
    ├── cdf_sap_data_dump         # required — Tag, Equipment, work-management data
    └── cdf_sharepoint_data_dump  # required — sample files + diagram-annotation pipeline
```


#### Steps

1. Add this module plus the ones above to your project with `cdf modules add`, then build and
   deploy (`cdf build && cdf deploy`).

   `cdf modules add` alone opens an interactive selector where you can check off
   `cfihos_oil_and_gas_extension`, `cdf_ingestion`, `cdf_sap_data_dump`, `cdf_sharepoint_data_dump`,
   and `cdf_pi_data_dump`. To skip the prompt, add them non-interactively instead:
   ```bash
   cdf modules add -d cfihos_oil_and_gas_extension
   cdf modules add -d cdf_ingestion
   cdf modules add -d cdf_sap_data_dump
   cdf modules add -d cdf_sharepoint_data_dump
   cdf modules add -d cdf_pi_data_dump
   ```
2. Upload the sample data with Cognite Toolkit >= 0.9. The commands load CSV rows into
   RAW and upload the SharePoint PDFs to CDF. They do not run the transformations.
   Add to `cdf.toml` once:
   ```toml
   [plugins]
   data = true
   ```
   then:
   ```bash
   cdf data upload dir modules/sourcesystem/cdf_sharepoint_data_dump/upload_data --cdf-project <project>
   cdf data upload dir modules/sourcesystem/cdf_sap_data_dump/upload_data --cdf-project <project>
   cdf data upload dir modules/sourcesystem/cdf_pi_data_dump/upload_data --cdf-project <project>
   ```
   Prepend your organization directory name if `modules/` sits under one.
3. After all three uploads finish, trigger `wf_all_ingestion` once in the CDF UI.
   The [shared workflow](../../common/cdf_ingestion/workflows/v1.WorkflowVersion.yaml)
   runs the SAP, PI and SharePoint transformations in dependency order. No source-specific
   workflows are needed.
4. Verify: `Tag`, `Equipment`, and `Files` instances appear in the configured instance space
   (default `inst_cfihos_oil_and_gas`), and annotated
   files show populated `assets` relations once the diagram-annotation transformations complete.

### Data Purge

```bash
cdf data purge space dm_dom_oil_and_gas
```

### Dependencies

- Python 3.11+, Cognite SDK 7.0+, pydantic 2.12.4+, duckdb 1.4+, polars 1.3+, pyyaml 6.0+

## Deployment

Deploy using Cognite Toolkit:

```bash
cdf build -c config.dev.yaml
cdf deploy
```

Configuration variables are defined in `default.config.yaml` and can be overridden per environment in `config.<env>.yaml` at the project root.

Deploy this enterprise module **before** the companion search module — the search module depends on the containers defined here.

### Access groups

Persona-led groups, additive to the foundation `admin_all_*` / `producer_all_*` / `consumer_all_*` groups. Set the source IDs per environment; `setup_project.py` removes these groups when `cdf_project_foundation` persona groups are deployed.

| Group (default name) | File | Grants |
|----------------------|------|--------|
| `admin_oil_and_gas_all_dev` | `auth/admin.Group.yaml` | Schema WRITE on enterprise + search spaces, dataset OWNER, location filter WRITE |
| `producer_oil_and_gas_dom_dev` | `auth/dom_producer.Group.yaml` | Instance WRITE in `instance_space`; schema READ |
| `producer_oil_and_gas_pp_dev` | `auth/ingestion.Group.yaml` | Run dump transformations and workflows: RAW READ, instance WRITE |
| `producer_oil_and_gas_wf_dev` | `auth/operator.Group.yaml` | Trigger and monitor dump workflows; no instance or schema WRITE |

For the standalone pipeline and operator groups, set `workflow_dataset_external_id` to match
`cdf_ingestion.dataset` (default `ds_ingestion_all`), which owns `wf_all_ingestion`. Keep
`dataset_external_id` aligned with the dump transformations (default `ds_oil_and_gas_all`).
Add the workflow setting to existing environment configs before building. If you deploy only
the model, omit the two pipeline groups unless the referenced workflow dataset already exists.

## Versioning policy

- `dm_enterprise_version` in `default.config.yaml` is the enterprise model version. Bump only on breaking enterprise view changes.
- Containers are **unversioned** and additive. A view version bump does not migrate stored values. For incompatible changes, migrate to a new container and keep the old one available while its data is needed.
- The search solution model has its own `dm_search_version` and bumps independently.

### Upgrading existing projects to AT-239

**Projects with data to retain:** do not run `cdf clean` as a migration step.

1. Keep existing container properties and add the new camelCase properties alongside them. Publish new
   enterprise and Search view versions for breaking changes, keeping the old views available.
2. Update writers and backfill the renamed node properties from the source. Verify values and relations
   through the new views before switching readers.
3. Preserve the original `AlarmRecord` container and stream. Keep a read path for historical field names
   and update producers for new events. Immutable records cannot be updated in place.
   [Deleting a record container permanently breaks access to its records](https://docs.cognite.com/cdf/dm/records/concepts/records_and_streams#record-containers),
   even if you recreate it with the same ID.

**Disposable demos only:** prefer a fresh project and reload the samples. If resetting an isolated demo,
review `cdf clean --dry-run` first. Plain `cdf clean` skips populated containers; `--drop-data` is destructive.

## Consumers

Maintain this list. Update in the same PR that bumps `dm_enterprise_version`. Until CDF exposes per-consumer version usage, this list is the safety net for breaking changes. See `cdf-enterprise-vs-solution.md` §10.

| Consumer | Pinned version | Owner | Notes |
|----------|---------------|-------|-------|
| `cfihos_oil_and_gas_extension_search` | v1 | this repo | Maps to enterprise containers and defines its own reverse relations. |
| _(add other consumers)_ | — | — | Atlas AI, IndustryCanvas, custom apps, etc. |

When deprecating an enterprise view, mark it in the view `description` with `[DEPRECATED — replaced by …]` and keep it deployed for a minimum 90-day window.

## Changelog

- **Navigation (AT-239):** `Tag.files`, `Tag.equipment`, `Tag.timeSeries` and `Tag.activities` now return enterprise views instead of generic CDM views. `Tag.activities` returns work orders only. The template stays at v1. For an existing deployment, check whether consumers need the broader CDM results and version the enterprise model before migrating those consumers.
- **Breaking (AT-239):** data model `dm_oil_and_gas_domain_model` → `OilAndGas_DOM`; location filter `cfihos_og_edm_location_filter` → `loc_oil_and_gas_all`; groups `gp_cdf_owner_*` / `gp_cdf_read_*` → persona groups `admin_oil_and_gas_all_dev`, `producer_oil_and_gas_{dom,pp,wf}_dev`. Config keys `data_model_external_id` / `data_model_name` → `enterprise_data_model_external_id` / `enterprise_data_model_name`; `owner_source_id` / `read_source_id` → `{admin,dom_producer,ingestion,operator}_source_id`.
- **Breaking (AT-239):** Before building, update the `cfihos_oil_and_gas_extension` block in each local `config.<env>.yaml` file: rename `space` → `enterprise_space` and `dm_version` → `dm_enterprise_version` to avoid unresolved variables.
- **Breaking (AT-239):** data set `ds_oil_and_gas_domain_model` → `ds_oil_and_gas_all` (`dataset_external_id` here and in `cdf_sap_data_dump`, `cdf_pi_data_dump` and `cdf_sharepoint_data_dump`). CDF data sets cannot be deleted: after the deploy the resources sit in the new data set and the old one stays empty.
- **Breaking (AT-239):** view and container properties renamed to camelCase: unit-of-measure properties `*_UOM` → `*Uom` (CFIHOS container keys such as `CFIHOS_40000503_UOM` are unchanged); `TimeSeriesData` `pi_*` / `opcua_*` → `pi*` / `opcua*` (e.g. `pi_tag` → `piTag`); `WorkOrder` `SPNCategory` / `SPNPriority` → `spnCategory` / `spnPriority`; `Tag` `CommonLCIProperties` / `FunctionalLocationProperties` → `commonLciProperties` / `functionalLocationProperties`; 15 PascalCase `AlarmRecord` fields (e.g. `AlarmState`) → camelCase, so external record producers must remap them; `Tag.additionalProperties` JSON key `commonLCIProperties` → `commonLciProperties`. View, container, data model and data set display names use sentence case (every container now has one, e.g. `Time series data`), and so do the property display names in the views, containers and search views (`Design pressure max UOM`, `PI point ID`); the CFIHOS generator writes container property names the same way. See [Upgrading existing projects](#upgrading-existing-projects-to-at-239).
- **Non-breaking (AT-239):** every property in the 12 hand-written enterprise containers has a description, copied from the view property that maps it; the `AlarmRecord` view and container share descriptions based on OPC alarm and event fields. `FailureMode.assets` has a btree index, like every other direct relation in the enterprise containers. Clearer descriptions for `WorkOrder.notSystemStatus`, `WorkOrderOperation.workAboveSeas`, the four PI compression and exception times and `Files.revisionFiles` (view, container and search view), and the data model description no longer names a past delivery date. Deploys in place with no version bump.
- **Non-breaking (AT-239):** `Tag` indexes `cfihosTagClassCodeIndex` → `cfihosTagClassCode` and `facilityIndex` → `facility`, so every index is named after its property (`facility` for `CFIHOS_10000005`). Deploying drops and rebuilds the two indexes; data is unchanged.
- **Docs (AT-239):** the architecture diagram is now `data_model_views.svg` (the drawio and PNG are removed), and design principle 6 says when to drop reverse relations if the enterprise model is split into domains.

- Toolkit 0.9: `cdf data upload dir` examples pass `--cdf-project <project>`; the Neat reference is replaced by the built-in `cdf build` rules; Toolkit >= 0.9 required for the sample-data upload.
- Toolkit 0.9: `cdf deploy` no longer takes `--env`; examples now run `cdf build -c config.<env>.yaml` before `cdf deploy`.
