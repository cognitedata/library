# CFIHOS Oil and Gas — Search Solution Model

A search-optimized **solution** data model for oil and gas operations. This module is the solution layer that consumes containers owned by the enterprise module [`cfihos_oil_and_gas_extension`](../cfihos_oil_and_gas_extension/README.md). The two modules are decoupled by design.

## Architecture

This module follows the layering described in `.cursor/skills/cognite-data-modeling/references/cdf-enterprise-vs-solution.md`:

| Layer | Lives in | Pattern |
|-------|----------|---------|
| **Enterprise** containers + views | `cfihos_oil_and_gas_extension` | `implements:` against `cdf_cdm` / `cdf_idm` for canonical CDM/IDM semantics |
| **Search solution** views (this module) | `dm_sol_oil_and_gas_search` | **Mapping** to enterprise and CDM/IDM containers only; no `implements:` |

Specifically:

- Views in this module **map** to enterprise containers (e.g. `cfihos_oil_and_gas_extension`'s `Tag`, `WorkOrder`, `TimeSeriesData` containers) and CDM/IDM containers using `container:` + `containerPropertyIdentifier:`. They have **no** `implements:` — neither enterprise nor CDM views. This decouples the search model's lifecycle from enterprise and CDM view version bumps. `CogniteDescribable.tags` is mapped as `labels` to avoid a naming collision with the `SearchTag` entity.
- Asset-hierarchy properties (`parent`, `root`, `path`, `children`) are exposed on `SearchTag` by referencing the `cdf_cdm:CogniteAsset` container directly and self-referencing within this space, so search-side traversal stays inside the search model. Use the enterprise `Tag` view for canonical `CogniteAsset` semantics in Asset Explorer / Industry Canvas.
- All reverse direct relations whose **forward** relation lives on a solution-shaped view (`SearchWorkOrder.assets`, `SearchNotification.assets`, `SearchTimeSeriesData.assets`, …) live on the matching view here (`SearchTag.workOrders`, `SearchTag.notifications`, `SearchTag.timeSeries`, …) — not on the enterprise side.
- View externalIds in this module carry a `Search` prefix (`SearchTag`, `SearchEquipment`, `SearchWorkOrder`, …) so solution views are never confused with the enterprise views of the same concept.
- Both modules write/read instances in the **shared instance space** (`inst_cfihos_oil_and_gas` by default, or `inst_{site}_cfihos_oil_and_gas` once the setup wizard has a site — the two modules' `instance_space` configs are kept in sync by the wizard). External IDs are stable across modules.

### Why the model is split into enterprise + search

The model is delivered as **two modules** that version independently:

| Module | Space | Role |
|--------|-------|------|
| `cfihos_oil_and_gas_extension` | `dm_dom_oil_and_gas` | Owns containers, indexes, and the canonical CDM/IDM-implementing views. Treated as the durable contract. |
| `cfihos_oil_and_gas_extension_search` (this one) | `dm_sol_oil_and_gas_search` | Maps to the enterprise containers. Hosts solution-shaped reverse relations. Free to bump versions independently. |

Reasons for the split (per `cdf-enterprise-vs-solution.md`):

1. **Containers are the durable contract.** Search views map to enterprise *containers* rather than `implements:`-ing enterprise *views*, so this model can re-shape and re-version without forcing enterprise consumers to migrate.
2. **Reverse relations live with their forward.** Forward direct relations on solution-shaped views (`SearchWorkOrder.assets`, `SearchNotification.assets`, `SearchTimeSeriesData.assets`, …) belong to this model, so the matching reverses (`SearchTag.workOrders`, `SearchTag.notifications`, `SearchTag.timeSeries`, …) live on `SearchTag` — not on the enterprise `Tag`.
3. **Single `CogniteAsset` per data model.** The enterprise `Tag` is the only `CogniteAsset` implementer. This module exposes asset-hierarchy properties (`parent`, `root`, `path`, `children`) on `SearchTag` by container mapping, self-referencing within this space.
4. **Independent lifecycles.** `dm_enterprise_version` (enterprise) and `dm_search_version` (search) bump separately so a search-side change never forces an enterprise version bump, and vice versa.

## Module structure

```
cfihos_oil_and_gas_extension_search/
├── default.config.yaml          # search_space, dm_search_version, enterprise_space ref, group
├── module.toml
├── auth/
│   └── sol_consumer.Group.yaml  # consumer_oil_and_gas_sol_dev (READ)
├── data_modeling/
│   ├── search.Space.yaml
│   ├── search.DataModel.yaml    # OilAndGasSearch_SOL
│   └── views/
│       ├── SearchTag.View.yaml
│       ├── SearchEquipment.View.yaml
│       ├── SearchTimeSeriesData.View.yaml
│       ├── SearchFiles.View.yaml
│       ├── SearchWorkOrder.View.yaml
│       ├── SearchWorkOrderOperation.View.yaml
│       ├── SearchNotification.View.yaml
│       ├── SearchFailureMode.View.yaml
│       ├── SearchFunctionalLocation.View.yaml
│       ├── SearchFunctionalLocationProperties.View.yaml
│       ├── SearchMaintenanceAndIntegrity.View.yaml
│       └── SearchCommonLCIProperties.View.yaml
└── locations/
    └── search.LocationFilter.yaml   # loc_oil_and_gas_search_all
```

## Access group

`consumer_oil_and_gas_sol_dev` (`auth/sol_consumer.Group.yaml`) reads the search and enterprise schema, the shared instance space, and the search location filter. Schema admin is `admin_oil_and_gas_all_*` in the enterprise module. The foundation wizard keeps this group because `consumer_all_*` does not grant access to the search schema or location filter.

Set `sol_consumer_source_id` (default `${SOL_CONSUMER_GROUP_SOURCE_ID}`) to the Search readers' group ID
for each environment. If an earlier wizard removed the group, restore `auth/sol_consumer.Group.yaml` and
the source ID from this module. For existing GitHub deployments, pass the environment variable through
the deploy jobs as shown in the [deployment template](../../common/cdf_project_foundation/templates/github/deploy.yml).

## Versioning policy

- `dm_search_version` (in `default.config.yaml`) bumps **independently** from `dm_enterprise_version` in the enterprise module. Bump it for any breaking change to a `Search*` view.
- `enterprise_space` is a **read-only reference**; never modify enterprise containers from this module.
- Container changes belong in the enterprise module. If you need a new property surfaced for search, add it to the enterprise container first, then add a corresponding mapping in the relevant `Search*` view.

## Consumers

Maintain this list. Update in the same PR that bumps `dm_search_version`. See `cdf-enterprise-vs-solution.md` §10.

| Consumer | Pinned version | Owner | Notes |
|----------|---------------|-------|-------|
| _(none yet)_ | — | — | Add entries as apps adopt this model. |

When deprecating a `Search*` view, mark it in the view `description` with `[DEPRECATED — replaced by …]` and keep it deployed for a minimum 90-day window.

## Pending work — phase 2

The 17 CFIHOS equipment-class views (`Pump`, `Valve`, `Compressor`, `HeatExchanger`, etc.) in the enterprise module do **not** yet have search-side mirrors. They are accessed in this model via the polymorphic `SearchTag.classSpecificProperties` relation (which has no `source` block — points to whichever class container the tag belongs to). Adding `Pump`, `Valve`, etc. as mapped views in this space is a follow-up.

The 18 CFIHOS class containers in the enterprise module also have **no btree indexes** yet. Adding a minimal index baseline (e.g. on identifier-like properties used in queries) is part of the same follow-up.

## Deployment

```bash
cdf build -c config.dev.yaml
cdf deploy
```

Deploy the enterprise module **first**, then this module. The search module depends on enterprise containers existing.

## Changelog

- **Breaking (AT-239):** view externalIds `Tag`, `Equipment`, … → `SearchTag`, `SearchEquipment`, …; `implements: CogniteDescribable` removed (all properties are container-mapped; `tags` is exposed as `labels` only). Data model `dm_oil_and_gas_domain_model_search` → `OilAndGasSearch_SOL`; location filter `cfihos_og_search_location_filter` → `loc_oil_and_gas_search_all`; new `consumer_oil_and_gas_sol_dev` group. Config key `search_dm_version` → `dm_search_version`; unused `enterprise_dm_version` removed.
- **Breaking (AT-239):** search view properties follow the enterprise camelCase renames (`*_UOM` → `*Uom`, `pi_*` / `opcua_*` → `pi*` / `opcua*`, `SPN*` → `spn*`, `SearchTag` `commonLciProperties` / `functionalLocationProperties`). View display names use sentence case.

- Toolkit 0.9: `cdf deploy` no longer takes `--env`; examples now run `cdf build -c config.<env>.yaml` before `cdf deploy`.
