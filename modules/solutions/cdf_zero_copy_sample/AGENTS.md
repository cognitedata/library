# AGENTS.md — Zero Copy Sync (`dp:zero_copy_sync`)

Guidance for AI agents configuring, customizing, validating, or deploying `modules/solutions/cdf_zero_copy_sample`.

## Module overview

This module deploys a **Data Product** wired for incremental Iceberg zero-copy synchronization via CDF Workflows and Data Modeling triggers. Following `common/cdf_dq_runtime`, it targets existing views (defaulting to Cognite Core Data Model `cdf_cdm`) and an existing instance space (`inst_location`) instead of creating sample containers, views, or seed nodes.

### Files in this module

- `data_modeling/data_product_schema.Space.yaml` — dedicated non-`cdf_*` schema space owned exclusively by the Data Product (`{{ dataProductSchemaSpace }}`).
- `data_products/zero_copy.DataProduct.yaml` — Data Product definition and `instanceScope` read bindings.
- `data_products/zero_copy.DataProductVersion.yaml` — published Data Product version listing synced views.
- `workflows/sync.Workflow.yaml` — deterministic workflow (`cdf_zero-copy-sync-{{ dataProductExternalId }}-{{ dataProductVersion }}`, `maxConcurrentExecutions: 1`).
- `workflows/sync.WorkflowVersion.yaml` — version `"1"` with a single parameterized `icebergSync` task (`sync-view`).
- `workflows/triggers/{asset,equipment,timeseries}.WorkflowTrigger.yaml` — per-view `dataModeling` triggers (`mode: noBackfill`) passing static view coordinates via `input`.
- `auth/zero_copy_sync.Group.yaml` — least-privilege CDF group for the workflow trigger principal and Data Product access.
- `default.config.yaml` — default module variables copied into `config.<env>.yaml`.

## Prerequisites (verify before deploying)

1. **CDF cluster feature flag**: `JAZZ_API_ICEBERG_SYNC_WORKER` must be enabled in the target CDF project.
2. **Cognite Toolkit version**: Must support the `icebergSync` workflow task type (introduced in `cognitedata/toolkit#3699`).
3. **Toolkit alpha flag**: `cdf.toml` must enable Data Products:
   ```toml
   [alpha_flags]
   data_products = true
   ```
4. **Pre-existing CDF resources**:
   - The synced views (`{{ schemaSpace }}:{{ view*ExternalId }}:{{ viewVersion }}`) must already exist (built-in for `cdf_cdm`).
   - `{{ instanceSpace }}` (default `inst_location`) must already exist in CDF; this module does **not** create or own it.
5. **Environment variables** (present in `.env` or CI secrets — **never print, log, or commit secret values**):
   - `ZERO_COPY_GROUP_SOURCE_ID` — IdP group object/source ID for `auth/zero_copy_sync.Group.yaml`.
   - `IDP_CLIENT_ID` and `IDP_CLIENT_SECRET` — M2M credentials used by `WorkflowTrigger` authentication; the principal must belong to a group with the capabilities in `auth/zero_copy_sync.Group.yaml`.

## Configuration variables (`default.config.yaml`)

Override under `variables.modules.solutions.cdf_zero_copy_sample` in `config.<env>.yaml`:

| Variable | Default | Created by module? | Notes / constraints |
| --- | --- | --- | --- |
| `schemaSpace` | `cdf_cdm` | No | Space containing the views to sync. |
| `viewVersion` | `v1` | No | Version string shared by the configured views. |
| `viewAssetExternalId` | `CogniteAsset` | No | First synced view external ID. |
| `viewEquipmentExternalId` | `CogniteEquipment` | No | Second synced view external ID. |
| `viewTimeSeriesExternalId` | `CogniteTimeSeries` | No | Third synced view external ID. |
| `instanceSpace` | `inst_location` | No | Existing instance space holding nodes to sync. |
| `dataProductSchemaSpace` | `dm_sol_zero_copy` | **Yes** | Exclusive schema space owned by the Data Product. Must **not** start with `cdf_` or belong to another Data Product. |
| `dataProductExternalId` | `zero-copy-core` | **Yes** | Must match `^[a-z]([a-z0-9_-]{0,98}[a-z0-9])?$`. |
| `dataProductVersion` | `"1.0.0"` | **Yes** | Semantic version (`major.minor.patch`). Bump when modifying views on an already-published version. |
| `triggerBatchSize` | `100` | N/A | Max changed nodes per trigger batch (also sets `with.nodes.limit`). |
| `triggerBatchTimeout` | `60` | N/A | Trigger batch flush timeout in seconds. |
| `zeroCopyGroupName` | `gp_zero_copy_sync` | **Yes** | CDF Group display name. |
| `zeroCopyGroupSourceId` | `${ZERO_COPY_GROUP_SOURCE_ID}` | No | IdP group source ID from environment. |
| `workflowClientId` | `${IDP_CLIENT_ID}` | No | Trigger authentication client ID from environment. |
| `workflowClientSecret` | `${IDP_CLIENT_SECRET}` | No | Trigger authentication client secret from environment. |

## Conventions & invariants (do not break)

- **Deterministic naming (required for Zero Copy Sync UI detection)**:
  - Workflow external ID: `cdf_zero-copy-sync-{{ dataProductExternalId }}-{{ dataProductVersion }}`
  - Trigger external ID: `cdf_zero-copy-sync-trigger-{{ dataProductExternalId }}-{{ dataProductVersion }}-<viewExternalId>-<viewVersion>`
  - Do **not** add `"ZeroCopyEnabled"` markers to descriptions — sync enablement is detected purely from the `cdf_zero-copy-sync-*` workflow.
- **Concurrency**: Keep `maxConcurrentExecutions: 1` on `sync.Workflow.yaml` so concurrent Iceberg table commits do not collide.
- **Task `project` parameter**: Omit `parameters.icebergSync.project` in `sync.WorkflowVersion.yaml`. Toolkit auto-fills it from `self.client.config.project` at deploy time and strips it on diff, while preserving `${workflow.input.*}` JSONPath expressions.
- **Adding or removing a synced view**: Update all three places together (and bump `dataProductVersion` if already published):
  1. `data_products/zero_copy.DataProduct.yaml` (`instanceScope`)
  2. `data_products/zero_copy.DataProductVersion.yaml` (`views`)
  3. `workflows/triggers/<name>.WorkflowTrigger.yaml` (matching `input` and `hasData` filter)
- **Least-privilege ACLs (`auth/zero_copy_sync.Group.yaml`)**:
  - `dataProductsAcl`: `CREATE`, `READ`, `UPDATE`, `DELETE` scoped to `dataProductExternalId`
  - `workflowOrchestrationAcl`: `READ`, `WRITE` (`all`)
  - `dataModelsAcl`: `READ` on `[schemaSpace, dataProductSchemaSpace]`, `WRITE` on `[dataProductSchemaSpace]`
  - `dataModelInstancesAcl`: `READ` on `[instanceSpace]`
  - `filesAcl`: `READ`, `WRITE` (`all`) — required for Iceberg Parquet/metadata files
  - `sessionsAcl`: `CREATE` (`all`) — required for workflow trigger sessions

## Validation & deployment steps

1. **Build and inspect locally** (safe, read-only):
   ```bash
   cdf build --config-yaml config.<env>.yaml -v
   cdf deploy --config-yaml config.<env>.yaml --dry-run
   ```
   - Offline `cdf build` without CDF credentials will emit `UNVERIFIED-REFERENCED-RESOURCE` warnings for `cdf_cdm` views/space and `inst_location`; verify there are **0 errors**.
2. **Confirm before mutating CDF**: Always ask the user for explicit confirmation before running live `cdf deploy` or `cdf clean`.
3. **Post-deploy initial sync**: Because every `WorkflowTrigger` uses `mode: noBackfill`, existing nodes are not synced automatically on first deploy. Trigger the workflow once per view (via Fusion Workflows UI, the Zero Copy Sync Flows app, or API) with:
   ```json
   {
     "space": "<schemaSpace>",
     "viewExternalId": "<viewExternalId>",
     "viewVersion": "<viewVersion>"
   }
   ```
   Subsequent node changes in `{{ instanceSpace }}` will trigger incremental syncs automatically.
