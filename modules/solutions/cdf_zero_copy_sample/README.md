# Zero Copy Sync (`dp:zero_copy_sync`)

Data Product module wired for incremental Iceberg zero-copy synchronization using CDF Workflows and Data Modeling triggers. Following `common/cdf_dq_runtime`, it targets existing Cognite Core Data Model (`cdf_cdm`) views (`CogniteAsset`, `CogniteEquipment`, `CogniteTimeSeries`) and an existing instance space (`inst_location`) by default — override any variable in `config.<env>.yaml`.

## What This Module Deploys

- **Data Modeling** (`data_modeling/`):
  - Dedicated schema space owned exclusively by the Data Product (`{{ dataProductSchemaSpace }}`). The synced views (`{{ schemaSpace }}`) and instance space (`{{ instanceSpace }}`) are not created or owned by this module.
- **Data Product** (`data_products/`):
  - `{{ dataProductExternalId }}` with `instanceScope` reading `{{ viewAssetExternalId }}`, `{{ viewEquipmentExternalId }}`, and `{{ viewTimeSeriesExternalId }}` from `{{ instanceSpace }}`.
  - Published `DataProductVersion` (`{{ dataProductVersion }}`) containing the three configured views.
- **Zero Copy Sync Workflow & Triggers** (`workflows/`):
  - Deterministic workflow `cdf_zero-copy-sync-{{ dataProductExternalId }}-{{ dataProductVersion }}` with `maxConcurrentExecutions: 1`.
  - Version `"1"` with a single parameterized `icebergSync` task (`sync-view`) that binds `${workflow.input.space}`, `${workflow.input.viewExternalId}`, and `${workflow.input.viewVersion}` (with `project` auto-resolved from the deployment target).
  - One `dataModeling` trigger (`mode: noBackfill`, `select: { nodes: {} }`) per view passing that view's static coordinates via `input`.
- **Auth Group** (`auth/zero_copy_sync.Group.yaml`):
  - Least-privilege ACLs for Data Products, Workflows, Data Modeling schema/instances, Files (Iceberg Parquet/manifests), and Sessions.

## Prerequisites

1. **CDF cluster feature flag**: `JAZZ_API_ICEBERG_SYNC_WORKER` must be enabled for your CDF project.
2. **Existing instance space**: `{{ instanceSpace }}` (default `inst_location`) must already exist in your CDF project (for example from `dp:quickstart`, `dp:industry_quickstart`, or your own project setup).
3. **Toolkit alpha flag**: Enable `data_products` in `cdf.toml`:
   ```toml
   [alpha_flags]
   data_products = true
   ```
4. **Toolkit version**: Requires Cognite Toolkit with `icebergSync` workflow task support.
5. **Environment variables** (`.env`):
   - `ZERO_COPY_GROUP_SOURCE_ID` — IdP group source ID for `auth/zero_copy_sync.Group.yaml`.
   - `IDP_CLIENT_ID` and `IDP_CLIENT_SECRET` — credentials used by the Data Modeling workflow triggers (must belong to a group with the capabilities above).

## Deploy

```bash
cdf build --env dev
cdf deploy --env dev --dry-run
cdf deploy --env dev
```

## Verify & Trigger an Initial Sync

1. Open the **Zero Copy Sync** Flows app — `{{ dataProductExternalId }}` (`v{{ dataProductVersion }}`) is detected automatically via its `cdf_zero-copy-sync-*` workflow and displayed as **Zero Copy Enabled**.
2. Because the triggers use `mode: noBackfill`, modify or upsert an instance in `{{ instanceSpace }}` (or trigger the workflow once manually with `{ "space": "<schemaSpace>", "viewExternalId": "CogniteAsset", "viewVersion": "v1" }`) to run an initial Iceberg table sync.
