# CDF SharePoint Module (CFIHOS) — Document synthetic data

## Overview

This module provides CFIHOS-shaped synthetic document data and the transformations that populate
the `Files` view and CFIHOS diagram-annotation edges of the CFIHOS Oil & Gas domain model
(`cfihos_oil_and_gas_extension`). The shared [CDF ingestion workflow](../../common/cdf_ingestion/README.md)
(`wf_all_ingestion`) runs the four SharePoint transformations alongside SAP and PI.

> **Quickstart:** If `cdf_file_annotation` is also installed, the foundation setup wizard removes
> the synthetic diagram-annotation inputs, three transformations and their shared workflow tasks
> from the project copy to avoid duplicate annotations. The `Files` transformation stays.

## Module Components

- `raw/sharepoint.Database.yaml` — the `raw_files_all_sharepoint` RAW database (`raw_database_sharepoint`).
- `raw/file.Table.yaml`, `diagram_annotation.Table.yaml` — RAW table definitions.
- `upload_data/` — manifests, synthetic CSV rows and sample PDFs in `data/`.
- `transformations/` — 4 transformations: `Files` population, `CogniteDiagramAnnotation`
  population (written to the base `cdf_cdm`/`CogniteCore` space), and the diagram-annotation
  connections that link annotated files to `Equipment` (owned by `cdf_sap_data_dump`) and `Tag`
  nodes.

## Deployment

### Prerequisites

- Cognite Toolkit 0.9 or later.
- The `cfihos_oil_and_gas_extension` data model module deployed to the same project/space.
- For the full [synthetic data setup](../../datamodels/cfihos_oil_and_gas_extension/README.md#testing-with-synthetic-data),
  deploy `cdf_ingestion`, `cdf_sap_data_dump` and `cdf_pi_data_dump` alongside this module.

### Adding to an existing Toolkit project

Add `sourcesystem/cdf_sharepoint_data_dump` to your package's module list and configure the variables
under `variables.modules.sourcesystem.cdf_sharepoint_data_dump` in your `config.<env>.yaml`.

**Upgrading:** Check the old `workflow_external_id` (`wf_diagram_annotation` before the rename,
then `wf_sharepoint_all_to_oil_and_gas`). Check both if you deployed both versions.
If deployed, remove `<workflow_external_id>_trigger` first and then the standalone workflow in CDF.
Removing local YAML alone does not stop a deployed trigger. Remove the old workflow files and settings
from your project. Move a custom schedule to `cdf_ingestion` only if it should run all sources.

With `cdf_file_annotation` installed, the wizard also removes both standalone workflow file sets
and the old `tr_diagram_annotation_all_to_*` annotation transformations from the local project.
It keeps the file ingestion transformation.

### Starting from scratch

```bash
cdf build -c config.<env>.yaml
cdf deploy
```

### Upload sample data and run ingestion

Enable the data plugin in `cdf.toml` once:

```toml
[plugins]
data = true
```

Upload the sample rows to RAW and the PDFs to CDF (prepend your organization directory if `modules/` sits under one):

```bash
cdf data upload dir modules/sourcesystem/cdf_sharepoint_data_dump/upload_data --cdf-project <project>
```

After uploading all three sources, run `wf_all_ingestion` once in CDF. There is no separate
SharePoint workflow. Without `cdf_ingestion`, run the transformations manually after the SAP
tags and equipment exist: files, diagram annotations, file-to-tag links, then file-to-equipment links.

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
│   ├── file.Manifest.yaml
│   ├── file.RawRows.csv
│   ├── diagram_annotation.Manifest.yaml
│   ├── diagram_annotation.RawRows.csv
│   ├── myFileMedata.Manifest.yaml
│   └── data/
└── transformations/
    └── <4 tr_sharepoint_all_to_oil_and_gas_*.Transformation.{yaml,sql} pairs>
```

## Support

For questions or issues, open an issue in the
[Cognite library repository](https://github.com/cognitedata/library) or reach out via Cognite
Hub.
