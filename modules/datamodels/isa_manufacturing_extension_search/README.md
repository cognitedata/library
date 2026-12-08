# ISA Manufacturing Search — ISA-95/ISA-88 search solution model

## Overview

A search-optimized **solution** (`_SOL`) data model for ISA-95/ISA-88 manufacturing operations. This
module is the solution layer over the containers owned by the enterprise module
[`isa_manufacturing_extension`](../isa_manufacturing_extension/README.md). It is schema-only: views,
a data model, a location filter and admin and consumer access groups — no containers, no instances, no
transformations. Sample RAW rows, PDFs, transformations and the load workflow live in
[`sourcesystem/cdf_isa_data_dump`](../../sourcesystem/cdf_isa_data_dump/README.md) (optional; drop
once real extractors are connected).

| Layer | Lives in | Pattern |
|-------|----------|---------|
| **Enterprise** containers + views | `isa_manufacturing_extension` (`dm_dom_isa_manufacturing`) | `implements:` CDM views for canonical CDM semantics |
| **Search solution** views (this module) | `dm_sol_isa_manufacturing_search` | **Map** enterprise and CDM containers only — no `implements:` |

- Views **map** enterprise containers (e.g. `Batch`, `WorkOrder`, `Equipment` in
  `dm_dom_isa_manufacturing`) and CDM containers (`CogniteDescribable`, `CogniteAsset`, `CogniteFile`,
  `CogniteTimeSeries`, …) with `container:` + `containerPropertyIdentifier:`. No view `implements:` an
  enterprise or CDM view, so this model versions independently of both.
- `name`, `description`, `tags` and `aliases` are mapped explicitly from `cdf_cdm:CogniteDescribable`
  on every view whose nodes carry them (the CDM-implementing entities and the ISA-95 hierarchy overlays
  that share the `ISAAsset` node). Views that already exposed the tags as `labels` keep that name
  instead of adding `tags`. `Batch` maps no Describable properties: batch nodes carry no Describable
  data, so mapping it would hide every batch from the view's default `hasData` filter.
- Views of CDM types map the properties CDF apps use to recognise them: `type` on `ISAAsset`, `isStep`
  and `type` on `ISATimeSeries`, `mimeType`, `isUploaded` and `uploadedTime` on `ISAFile`, and
  `startTime` / `endTime` on `WorkOrder` and `Operation`.
- Asset-hierarchy properties (`parent`, `root`, `path`, `children`) on the search `ISAAsset` view map
  the `CogniteAsset` container and self-reference within this space.
- Reverse direct relations (`ISAAsset.activities`, `ISAAsset.timeSeries`, `Equipment.activities`, …)
  are re-declared here `through` the search views; the enterprise model declares its own copies.
- Nodes and edges live in the shared instance space (`inst_isa_manufacturing`, or
  `inst_{site}_isa_manufacturing` once the foundation setup wizard has a site; the wizard keeps both
  modules' `instance_space` in sync).

### View externalIds — deliberate exception to the industry template

The industry template prefixes search view externalIds (`SearchTag`, `SearchEquipment`, …). This module
keeps the **same externalIds as the enterprise views** (`ISAAsset`, `Equipment`, `WorkOrder`, …) in its
own space for compatibility with existing consumers. Files are still named `Search<Entity>.View.yaml`.
Because the spaces differ there is no collision; always qualify the view with its space.

## Module Components

| Resource | Files | Identifier (default) |
|----------|-------|----------------------|
| Schema space | `data_modeling/search.Space.yaml` | `{{ search_space }}` (`dm_sol_isa_manufacturing_search`) |
| Views | `data_modeling/views/Search<Entity>.View.yaml` (26) | `<Entity>` |
| Data model | `data_modeling/search.DataModel.yaml` | `{{ search_data_model_external_id }}` (`ISA_Manufacturing_Search_SOL`) `{{ dm_search_version }}` (`v2`) |
| Location filter | `locations/search.LocationFilter.yaml` | `{{ search_location_filter_external_id }}` (`loc_isa_manufacturing_search`) |
| Access groups | `auth/admin.Group.yaml`, `auth/sol_consumer.Group.yaml` | `{{ search_admin_group_name }}` (`admin_isa_sol_dev`), `{{ sol_consumer_group_name }}` (`consumer_isa_sol_dev`) |

### Access groups

| File | Default name | Source ID variable | Purpose |
|------|--------------|--------------------|---------|
| `auth/admin.Group.yaml` | `admin_isa_sol_dev` | `ISA_ADMIN_GROUP_SOURCE_ID` | Schema WRITE on the search space, read the enterprise schema, search location filter |
| `auth/sol_consumer.Group.yaml` | `consumer_isa_sol_dev` | `ISA_SOL_CONSUMER_GROUP_SOURCE_ID` | Read the search and enterprise schema, the instance space and the search location filter |

The search admin group maps to the same IdP group as `admin_isa_all_*` in the enterprise module, so
one admin group covers both models while each module only scopes the resources it owns. Keep
`search_admin_source_id` in sync with the enterprise `admin_source_id`. Rename
`search_admin_group_name` per environment the same way (for example `admin_isa_sol_prod`). Both
groups are additive to the foundation `admin_all_*` / `consumer_all_*` groups.

### Configuration

All variables live in `default.config.yaml`; override them under
`variables.modules.datamodels.isa_manufacturing_extension_search` in `config.<env>.yaml`.

| Variable | Purpose |
|----------|---------|
| `enterprise_space` | Space owning the enterprise containers (read-only reference) |
| `search_space` | Schema space for this model |
| `instance_space` | Shared instance space — keep in sync with the enterprise module |
| `search_data_model_external_id` / `search_data_model_name` | Data model id and display name |
| `dm_search_version` | Version of every search view and the data model |
| `search_location_filter_external_id` / `_name` | Search location filter |
| `search_admin_group_name` / `search_admin_source_id` | Search admin group name and IdP source ID |
| `sol_consumer_group_name` / `sol_consumer_source_id` | Consumer group name and IdP source ID |

Keep `enterprise_space` and `instance_space` in sync with
`variables.modules.datamodels.isa_manufacturing_extension`.

## Deployment

### Prerequisites

- Cognite Toolkit ≥ 0.9.
- `isa_manufacturing_extension` deployed first — `cdf build` resolves the enterprise containers in
  `dm_dom_isa_manufacturing` from CDF, not from the local build.
- `ISA_ADMIN_GROUP_SOURCE_ID` and `ISA_SOL_CONSUMER_GROUP_SOURCE_ID` set.

### Deploy

```bash
# 1. Enterprise containers/views first
cdf build -c config.dev.yaml
cdf deploy   # with isa_manufacturing_extension selected

# 2. Then this module (redeploy enterprise + search in the same window when upgrading:
#    enterprise admin no longer scopes the search space until this group is deployed)
cdf build -c config.dev.yaml
cdf deploy
```

If you previously overrode `search_space` or `search_location_filter_external_id` under
`variables.modules.datamodels.isa_manufacturing_extension`, move those overrides to
`variables.modules.datamodels.isa_manufacturing_extension_search`.


### Build validation

`cdf build` validates with its built-in rules ([`[rules]` section and insight codes](https://docs.cognite.com/cdf/deploy/cdf_toolkit/api/cdf_toml#the-rules-section)).
A `MISSING-REFERENCED-RESOURCE` insight for a container such as `dm_dom_isa_manufacturing:Area` means
the enterprise containers are not in your CDF project yet — deploy `isa_manufacturing_extension` first,
then rebuild.

## Module Structure

```
isa_manufacturing_extension_search/
├── module.toml
├── default.config.yaml
├── README.md
├── auth/
│   ├── admin.Group.yaml
│   └── sol_consumer.Group.yaml
├── data_modeling/
│   ├── search.Space.yaml
│   ├── search.DataModel.yaml
│   └── views/
│       └── Search<Entity>.View.yaml     # 26: Area, Batch, ControlModule, Enterprise, Equipment,
│                                        # EquipmentModule, ISAAsset, ISAFile, ISATimeSeries, Material,
│                                        # MaterialLot, Operation, Personnel, Phase, Procedure,
│                                        # ProcessCell, ProcessParameter, ProductDefinition,
│                                        # ProductRequest, ProductSegment, QualityResult, Recipe,
│                                        # Site, Unit, UnitProcedure, WorkOrder
└── locations/
    └── search.LocationFilter.yaml
```

## Versioning policy

- `dm_search_version` bumps **independently** of `dm_enterprise_version` in the enterprise module.
  Bump it for any breaking change to a search view.
- `enterprise_space` is a read-only reference; never modify enterprise containers from this module.
  To surface a new property, add it to the enterprise container first, then map it here.
- **v2** removed `implements: CogniteDescribable` from all search views and mapped the Describable
  container properties explicitly (map-only solution model). Views are immutable per version, so this
  required the bump from v1. v2 also drops `name`, `description`, `tags`, `aliases` and the duplicate
  `procedure` reverse from `Batch`, and renames the reverses `productSegment` → `productSegments` and
  `WorkOrder.productRequest` → `productRequests`. Re-point consumers from `v1` to `v2`; keep v1 deployed
  through the deprecation window.

## Consumers

Update this list in the same PR that bumps `dm_search_version`.

| Consumer | Pinned version | Owner | Notes |
|----------|---------------|-------|-------|
| _(none yet)_ | — | — | Add entries as apps (Search, Atlas AI, Industrial Canvas) adopt `ISA_Manufacturing_Search_SOL`. |

When deprecating a search view, mark its `description` with `[DEPRECATED — replaced by …]` and keep it
deployed for at least 90 days.

### Open follow-ups

- **`ISAAsset.assetSpecific` connection typing:** the polymorphic relation has no end node type; define
  it when consumers need typed traversal.
- **Index baseline:** btree indexes on direct relations live in `isa_manufacturing_extension`; search
  views get them through container mapping.

## Support

For issues, questions, or contributions, open an issue or pull request in the
[cognitedata/library](https://github.com/cognitedata/library) repository.
