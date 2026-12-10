# ISA Manufacturing Extension — Agent adaptation contract (SPEC)

> Start at **How to extend** when wiring this template to a real project. The README summarizes this
> contract; this file holds the full procedure. Agents should read the README first (cog-vd
> `cdf-data-modeling` W1a), then this file.

## 1. How to extend — replace demo with real sources

The template ships **demo** RAW tables, sample rows, sample PDFs and example property values (in
[`sourcesystem/cdf_isa_data_dump`](../../sourcesystem/cdf_isa_data_dump/README.md)) so the pack runs end to
end. Adopting it means swapping that demo surface for the project's real extractors and field names
**before the first production deploy** — after that, container properties cannot be removed (§6).

### Demo surface agents must grep

| Marker | Where | Meaning |
|--------|-------|---------|
| `cdf_isa_data_dump` / `raw_manufacturing_all_isa` | Config, RAW, transformations, workflow | Demo source module — replace with project RAW / extractors |
| `tr_isa_*` | `cdf_isa_data_dump/transformations` | Demo transformations; one per target view or relation |
| `isa_manufacturing_file_*` | `cdf_isa_data_dump/upload_data/data` | Placeholder PDFs; replace with the real document source |

```bash
rg -n "raw_manufacturing_all_isa|cdf_isa_data_dump" modules/
rg -n "^externalId:|destinationType:" modules/sourcesystem/cdf_isa_data_dump/transformations
```

### Ordered procedure (do not skip)

1. **Inventory the demo surface.** Run the greps above. List every entity with a real source and every
   entity without one.
2. **Set instance spaces from the derived domain.** The template ships one instance space,
   `{{ instance_space }}` (`inst_isa_manufacturing`; the foundation wizard sets `inst_{site}_isa_manufacturing`).
   Change or add spaces to match how the domain is used (site, plant, access boundary). Do not split by
   source system. Update location filters, group scopes, transformation `instanceSpace` and every
   `node_reference`. Spaces are permanent; decide before the first production deploy.
3. **Map real sources → template.** Fill the §3 worksheet (source system → field → view → container
   property → action) and confirm it with the developer before editing YAML.
4. **Trim unused types first** (§5). Free now; hard later.
5. **Swap demo properties for source fields.** Drop, rename (§7) or replace each demo property. Never
   invent a custom property that duplicates CDM/IDM (§4) — map to the CDM/IDM field instead.
6. **Point ingestion at real RAW.** Replace `cdf_isa_data_dump` with project RAW / extractors and stop
   deploying the dump module in that environment.
7. **Extend only for gaps.** Pre-production: add the property on the existing ISA container. After
   go-live: add it on a **new extension container** mapped into the view. Never edit CDM/IDM containers.
8. **Align search `_SOL`.** Update or remove search views and reverses for every container you kept,
   renamed, trimmed or added. Search stays schema-only (no containers, no transformations). Point the
   search location filter at the same instance spaces.
9. **Validate** (§8).

### Done when

- [ ] No transformation still reads `raw_manufacturing_all_isa` in the target environment, and
      `cdf_isa_data_dump` is not deployed there
- [ ] The §3 worksheet is filled and checked into the project
- [ ] Instance spaces match the derived domain; no space is named after a source system
- [ ] §8 gate is green

### Do not

- Rename or remove contract wiring (`implements`, `requires`, typed `source`, CDM maps) without model-owner approval
- Leave the demo dump enabled beside production extractors writing the same nodes
- Put source-system or site names into permanent identifiers (view ids, property ids)

## 2. Stable contract vs scaffolding

| Kind | Examples | Agent action |
|------|----------|--------------|
| Contract | `ISAAsset implements CogniteAsset` (single asset implementer), `WorkOrder`/`Operation implements CogniteActivity`, `ISATimeSeries implements CogniteTimeSeries`, `ISAFile implements CogniteFile`, `Equipment implements CogniteEquipment`, ISA-95 overlay views sharing the `ISAAsset` externalId, search module = schema only | Keep; change only with model-owner approval |
| Domain scaffolding | ISA-95 / ISA-88 / Level 3 entity properties (`areaType`, `batchId`, `recipeVersion`, …) | Rename/replace/delete to match the source before first prod deploy |
| Sample data | `cdf_isa_data_dump` (RAW, transformations, workflow, PDFs) | Replace with real extractors/RAW before production |

The ISA containers are **adopter-owned scaffolding**, not an upstream contract: adapting them in place
before the first production deploy is fine. After that, new properties go on a new extension container.

## 3. Mapping worksheet (fill per adoption)

| Source system | Source field | Target view | Container property | Action (keep / replace / drop) |
|---------------|--------------|-------------|--------------------|--------------------------------|
| | | | | |

## 4. Collision blacklist

Never use these as **custom** property ids on a view that `implements` a CDM type (or a container that
type requires) — they already exist there:

`name`, `description`, `tags`, `aliases`, `sourceId`, `source`, `sourceContext`, `sourceCreatedTime`,
`sourceUpdatedTime`, `sourceCreatedUser`, `sourceUpdatedUser`, `unit`, `sourceUnit`, `type`, `parent`, `root`,
`path`, `assets`, `asset`, `equipment`, `equipmentType`, `manufacturer`, `serialNumber`, `files`, `timeSeries`,
`category`, `mimeType`, `directory`, `isUploaded`, `uploadedTime`, `isStep`, `startTime`, `endTime`,
`scheduledStartTime`, `scheduledEndTime`, …

Also never use reserved container property names (`space`, `externalId`, `createdTime`, `lastUpdatedTime`,
`deletedTime`, `version`, …) or reserved view/container ids (`File`, `TimeSeries`, `String`, `Query`, …).

## 5. Add / trim an entity

Every entity touches the same set of files:

| Layer | Files |
|-------|-------|
| Enterprise | `data_modeling/containers/<Entity>.Container.yaml`, `data_modeling/views/<Entity>.View.yaml`, `enterprise.DataModel.yaml` entry, `source`/`through` on related enterprise views |
| Search | `isa_manufacturing_extension_search/data_modeling/views/Search<Entity>.View.yaml` (view externalId `Search<Entity>`), `search.DataModel.yaml` entry, reverses on related search views |
| Processing | `tr_isa_all_to_<entity>.Transformation.{yaml,sql}`, workflow task in `wf_isa_all_to_manufacturing.WorkflowVersion.yaml`, RAW table + sample rows (demo) or project RAW |

**Add:** new container (`usedFor: node`, description, indexes on every direct relation), new view with
`source` on every direct, add to the data model, add the search view + reverses, add ingestion.
**Trim (before prod):** remove the rows above for the entity, and the `source`/`through` references to it
on other views.

## 6. Permanence and versioning

- Container and property identifiers are permanent once deployed. Rename only before the first
  production deploy; after that, add a new property, migrate, then retire the old one.
- Containers are unversioned and additive after deploy.
- Breaking view change → bump `dm_enterprise_version` (enterprise) or `dm_search_version` (search) and
  every reference (`source`, `through`, `implements`, data model `views:`). Update README *Consumers*.
- Keep previous view versions for the agreed deprecation window (90 days default).

## 7. Naming

| Resource | Pattern | Example |
|----------|---------|---------|
| Data model | `PascalCase_DOM` / `_SOL` | `ISA_Manufacturing_DOM`, `ISA_Manufacturing_Search_SOL` |
| DM space | `dm_dom_*` / `dm_sol_*` | `dm_dom_isa_manufacturing`, `dm_sol_isa_manufacturing_search` |
| Instance space | `inst_{snake_case}` | `inst_isa_manufacturing`, `inst_oslo_isa_manufacturing` |
| View / container | PascalCase, singular, not reserved | `ProcessCell`, `MaterialLot` |
| Property | camelCase, including reverse relations; no reserved names such as `version` | `recipeVersion`, `processCells` |
| Location filter | `loc_{location}` | `loc_manufacturing_all`, `loc_manufacturing_search_all` |
| Data set | `ds_{data_type}_{location}` | `ds_manufacturing_all` |
| Transformation | `tr_{source}_{location}_to_{target}` | `tr_isa_all_to_site` |
| Workflow / trigger | `wf_{source}_{location}_to_{target}` / `trigger_` + workflow id | `wf_isa_all_to_manufacturing` |
| Access group | `<persona>_isa_<type>_<environment>`; types `all`, `pp`, `dom`, `sol`, `wf` | `producer_isa_pp_prod`, `consumer_isa_sol_prod` |

`dom`, `sol` and `wf` are template-specific group type tokens (same vocabulary as the industry template);
`cdf-naming-check` should treat them as approved for this pack.

**Spaces:** The search schema space (`search_space` in `isa_manufacturing_extension_search`) is
schema-only. There is no search instance space; nodes and edges live in `{{ instance_space }}`.

## 8. Validation gate

```bash
cdf build -c config.dev.yaml
cdf deploy --dry-run -c config.dev.yaml
python validate_packages.py          # from a library checkout
```

Then apply the cog-vd skills `cdf-naming-check` and `cdf-data-modeling` to every changed file, and
confirm instance counts against the source after the first non-demo deploy.
