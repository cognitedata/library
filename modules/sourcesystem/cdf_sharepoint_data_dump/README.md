# CDF SharePoint Module (CFIHOS) — Document synthetic data

## Overview

This module provides CFIHOS-shaped synthetic document data and the transformations that populate
the `Files` view and CFIHOS diagram-annotation edges of the CFIHOS Oil & Gas domain model
(`cfihos_oil_and_gas_extension`). It ships CFIHOS-shaped file metadata and P&ID diagram annotation 
records instead of the SharePoint-style sample data.

> **Diagram-annotation cleanup:** the `diagram_annotation.*` RAW data, its 3 transformation
> pairs, and the standalone `wf_sharepoint_all_to_oil_and_gas.*` workflow work on their own — this module
> doesn't require `contextualization/cdf_file_annotation` to produce annotation edges. But
> `dp:quickstart` installs both, and running both together would write competing
> `CogniteDiagramAnnotation` edges. `common/cdf_project_foundation`'s setup wizard
> (`setup_project.py`) detects this and automatically removes the diagram-annotation files
> from your project (and the matching tasks from `common/cdf_ingestion`'s workflow) the first
> time it runs — nothing is removed from the library module itself, and a project using only
> this module keeps the synthetic pipeline unchanged. `tr_sharepoint_all_to_oil_and_gas_file` (populates `Files`)
> is never removed by either path.

## Module Components

- `raw/sharepoint.Database.yaml` — the `raw_files_all_sharepoint` RAW database (`raw_database_sharepoint`).
- `raw/file.Table.yaml`, `diagram_annotation.Table.yaml` — RAW table definitions.
- `upload_data/RAW/` — matching manifests, synthetic CSV rows, and a `resources/` folder used by
  the file manifest.
- `transformations/` — 4 transformations: `Files` population, `CogniteDiagramAnnotation`
  population (written to the base `cdf_cdm`/`CogniteCore` space), and the diagram-annotation
  connections that link annotated files to `Equipment` (owned by `cdf_sap_data_dump`) and `Tag`
  nodes.

## Deployment

### Prerequisites

- Cognite Toolkit.
- The `cfihos_oil_and_gas_extension` data model module deployed to the same project/space.
- `cdf_sap_data_dump` deployed first (or in the same run) so the `Equipment` and `Tag` nodes
  referenced by the diagram-annotation connection transformations exist.

### Adding to an existing Toolkit project

Add `sourcesystem/cdf_sharepoint_data_dump` to your package's module list and configure the variables
under `variables.modules.cdf_sharepoint_data_dump` in your `config.<env>.yaml`.

### Starting from scratch

```bash
cdf-tk build --env <your-env>
cdf-tk deploy --env <your-env>
```

### Upload sample RAW

Enable the data plugin in `cdf.toml` once:

```toml
[plugins]
data = true
```

Then upload this module's sample rows (prepend your organization directory if `modules/` sits under one):

```bash
cdf data upload dir modules/sourcesystem/cdf_sharepoint_data_dump/upload_data --cdf-project <project>
```

Run the transformations after upload so the RAW tables have the sample columns and rows.

## Module Structure

```
cdf_sharepoint_data_dump/
├── module.toml
├── default.config.yaml
├── raw/
│   ├── sharepoint.Database.yaml
│   ├── file.Table.yaml
│   └── diagram_annotation.Table.yaml
├── upload_data/
│   └── RAW/
│       ├── file.Manifest.yaml
│       ├── file.RawRows.csv
│       ├── diagram_annotation.Manifest.yaml
│       ├── diagram_annotation.RawRows.csv
│       └── resources/
├── transformations/
│   └── <4 tr_sharepoint_all_to_oil_and_gas_*.Transformation.{yaml,sql} pairs>
└── workflows/
    └── wf_sharepoint_all_to_oil_and_gas.{Workflow,WorkflowVersion,WorkflowTrigger}.yaml
```

## Support

For questions or issues, open an issue in the
[Cognite library repository](https://github.com/cognitedata/library) or reach out via Cognite
Hub.
