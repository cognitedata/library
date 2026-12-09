# CDF ISA Manufacturing Module — ISA-95/ISA-88 sample data

## Overview

Synthetic ISA-95/ISA-88 manufacturing sample data and the transformations that load it into the
`ISA_Manufacturing_DOM` enterprise data model
([`isa_manufacturing_extension`](../../datamodels/isa_manufacturing_extension/README.md)).

The data model modules define schema only. This module owns the demo surface — RAW tables, sample
rows, sample PDFs, transformations and the workflow — so it can be dropped once real extractors
are connected. All RAW rows live in `raw_manufacturing_all_isa` and all instances are written to
`inst_isa_manufacturing`.

> **Optional search companion:** deploy
> [`isa_manufacturing_extension_search`](../../datamodels/isa_manufacturing_extension_search/README.md)
> after the enterprise module if you want the search-optimized `_SOL` views over the same instances.

Every transformation always does a full load with `conflictMode: upsert` (no `is_new()`). This is a
sample-data choice; for incremental loads on a real source, follow the `cdf-transformation` skill.
`ignoreNullFields` is `true` only where several transformations write to the same nodes (the
`ISAAsset` tree and its ISA-95 overlays, control modules, equipment modules, work orders and files);
single-writer views use `false`, so a value removed in RAW is cleared on the next run.

## Module Components

- `raw/isa.Database.yaml` — the RAW database `raw_manufacturing_all_isa`.
- `raw/isa_*.Table.yaml` — 20 RAW tables, one per ISA entity (asset, batch, equipment, recipe, …).
- `upload_data/` — a `Manifest.yaml` and `RawRows.csv` per table, plus `isa_file_content.Manifest.yaml`
  and `data/` with 100 placeholder PDFs. The PDFs upload as `isa_manufacturing_file_<fileName>`, the
  same externalId `tr_isa_all_to_isa_file` writes, so the file nodes carry the PDF content.
- `transformations/` — 29 `tr_isa_*` transformations (RAW → `ISA_Manufacturing_DOM` views).
  External IDs follow `tr_isa_<raw_table>_all_to_<target_view>`. The RAW table token goes beyond the
  two-token `tr_<source>_<location>_to_<target>` pattern on purpose: several tables write the same view
  (`tr_isa_asset_all_to_isa_asset` and `tr_isa_control_module_all_to_isa_asset`), so the table keeps
  the IDs unique.
- `workflows/` — `wf_isa_all_to_manufacturing` (Workflow, WorkflowVersion).
  No schedule trigger; run the workflow manually after deploy.

The workflow builds the `ISAAsset` tree first, then runs the ISA-95 overlays
(Enterprise, Site, Area, ProcessCell, Unit, EquipmentModule) in parallel, followed by personnel,
control modules, files, equipment, work orders, time series, the ISA-88 procedural chain and the
ISA-95 Level 3 production entities. Each task depends on the loads whose nodes it references, and
any failed task aborts the workflow.

## Deployment

### Prerequisites

- Cognite Toolkit ≥ 0.9 (sample-data upload uses `cdf data upload dir --cdf-project`).
- The `isa_manufacturing_extension` data model module deployed with the same identifiers:
  space `dm_dom_isa_manufacturing`, instance space `inst_isa_manufacturing`, data model
  `ISA_Manufacturing_DOM` `v1`, and data set `ds_manufacturing_all`.
- An ingestion service principal (`IDP_CLIENT_ID` / `IDP_CLIENT_SECRET`) that runs the
  transformations and the workflow. It needs RAW READ on `raw_manufacturing_all_isa`, instance
  WRITE on the instance space and transformation/workflow access on the data set — the
  `producer_isa_pp_*` group from `isa_manufacturing_extension` grants exactly this.
- Deploying this module and uploading the sample rows needs RAW WRITE, transformation/workflow WRITE
  and data set access — the ISA persona groups do not grant RAW WRITE, so use the deploying
  principal (for example the foundation `admin_all_*` group).

### Adding to an existing Toolkit project

Add `sourcesystem/cdf_isa_data_dump` to your package's module list. Defaults live in
`default.config.yaml`; override under
`variables.modules.sourcesystem.cdf_isa_data_dump` in `config.<env>.yaml` only when needed.
Keep the shared identifiers in sync with
`variables.modules.datamodels.isa_manufacturing_extension`.

Deploy order: `isa_manufacturing_extension` → `isa_manufacturing_extension_search` (optional) →
`cdf_isa_data_dump`.

### Starting from scratch

```bash
cdf build -c config.dev.yaml
cdf deploy
```

### Upload sample RAW

Enable the data plugin in `cdf.toml` once:

```toml
[plugins]
data = true
```

Then upload this module's sample rows (prepend your organization directory if `modules/` sits under one):

```bash
cdf data upload dir modules/sourcesystem/cdf_isa_data_dump/upload_data --cdf-project <project>
```

The manifests hard-code `dbName: raw_manufacturing_all_isa` and the file space `inst_isa_manufacturing`
because upload runs outside Toolkit variable substitution; change them if you override
`raw_database_isa` or `instance_space` (for example a site-derived space from the foundation wizard).

Then run `wf_isa_all_to_manufacturing` from the CDF UI.

### Upgrading from the ISA sample data in `isa_manufacturing_extension`

Earlier versions shipped the sample data inside `isa_manufacturing_extension`, with different
identifiers. `cdf deploy` creates the new resources and leaves the old ones in CDF, where they can
still be scheduled or run. After deploying this module, delete:

- The old transformations named `tr_isa_<entity>_all_to_<target>` (for example
  `tr_isa_asset_all_to_area`). The new ones are `tr_isa_all_to_<target>`, plus
  `tr_isa_all_to_isa_asset_control_module` and `tr_isa_all_to_equipment_module_equipment`.
- Workflow version `1` of `wf_isa_all_to_manufacturing`, which runs the old
  transformations. This module deploys version `v1`.
- The RAW database `isa_all_manufacturing`, after uploading the sample rows to
  `raw_manufacturing_all_isa`.
- The old file nodes in `inst_isa_manufacturing`: `isa_manufacturing_file_<name>` without the
  `.pdf` suffix, and `isa_manufacturing_file_FILE_<name>`. The new IDs end in `.pdf`.

## Module Structure

```
cdf_isa_data_dump/
├── module.toml
├── default.config.yaml
├── README.md
├── isa_workflow.png
├── raw/
│   ├── isa.Database.yaml
│   └── isa_<entity>.Table.yaml            # 20 tables
├── upload_data/
│   ├── isa_<entity>.{Manifest.yaml,RawRows.csv}
│   ├── isa_file_content.Manifest.yaml
│   └── data/*.pdf                          # 100 placeholder PDFs
├── transformations/
│   └── tr_isa_*.Transformation.{yaml,sql}  # 29 pairs
└── workflows/
    └── wf_isa_all_to_manufacturing.Workflow{,Version}.yaml
```

## Support

For issues, questions, or contributions, open an issue or pull request in the
[cognitedata/library](https://github.com/cognitedata/library) repository.
