# ISA Manufacturing Extension — ISA-95/ISA-88 enterprise data model

## Overview

This module provides an **enterprise** (`_DOM`) ISA-95/ISA-88 manufacturing domain model for Cognite
Data Fusion (CDF). It defines the schema and instance spaces, 24 containers, 26 views that extend the
Cognite Core Data Model (CDM), the composed data model `ISA_Manufacturing_DOM`, a data set, a location
filter and persona access groups. It is a template: it holds placeholders and structures that a
project adapts — add or remove properties and views to match the customer's sources.

The module defines **schema only**. Sample RAW rows, PDFs, transformations and the load workflow live
in [`sourcesystem/cdf_isa_data_dump`](../../sourcesystem/cdf_isa_data_dump/README.md), which can be
dropped once real extractors are connected.

> **Companion search solution module:** [`isa_manufacturing_extension_search`](../isa_manufacturing_extension_search/README.md)
> provides a search-optimized `_SOL` model that **maps to** the enterprise containers defined here
> without `implements:`-ing the enterprise views. The two modules version independently and live in
> separate spaces (`dm_dom_isa_manufacturing` vs. `dm_sol_isa_manufacturing_search`).

**consumers:**

- `ISA_Manufacturing_Search_SOL` (`{{ search_dm_version }}`, default `v1`) — maps the enterprise
  **containers** only, so it is not pinned to an enterprise view version; container changes still
  affect it
- Sample dump transformations in [`cdf_isa_data_dump`](../../sourcesystem/cdf_isa_data_dump/README.md)
  (write through the enterprise views at `{{ dm_enterprise_version }}`, default `v1`) and workflow
  `wf_all_isa_raw_to_isa_manufacturing`

### Key principles

- Extends the Core Data Model (CDM): `ISAAsset` is the single `CogniteAsset` implementer; `WorkOrder`
  implements `CogniteActivity`, `ISATimeSeries` implements `CogniteTimeSeries`, `ISAFile` implements `CogniteFile`.
- `WorkOrder` and `Operation` use CDM `CogniteActivity`, not IDM `CogniteMaintenanceOrder` / `CogniteOperation`:
  an ISA-95 Level 3 work order is a manufacturing execution instruction (production or maintenance), and
  IDM is shaped for maintenance work management. If maintenance orders come from an EAM/CMMS (SAP PM,
  Maximo), model them on IDM in a separate module and link them to `Equipment` / `ISAAsset`.
- The data model lists only the CDM views the ISA views implement or relate to; 3D and annotation
  views are left out. Add them to `enterprise.DataModel.yaml` if a consumer navigates them through this model.
- Purpose-specific containers (not generic), so each entity can be indexed for its own queries.
- Separates properties by ISA-95 hierarchy level and reuses the asset externalId across the
  hierarchy overlay views (Enterprise, Site, Area, ProcessCell, Unit, EquipmentModule) for easy
  navigation in Search and Canvas.
- AI-friendly names and descriptions on every view and property.

### Data model architecture diagram

![ISA Manufacturing Data Model: views and relations](isa_data_model_views.svg)

The diagram shows all 26 views and every direct relation between them, labelled with the property
name. A solid arrow has a `multi_reverse_direct_relation` declared back on the target; a dashed arrow
is one-way. The views are grouped by standard and purpose:

- **Physical model (where)**: Enterprise → Site → Area (shared ISA-95 / ISA-88 levels) → ProcessCell →
  Unit → EquipmentModule → ControlModule, plus Equipment
- **ISA-88 batch control (how)**: Recipe → Procedure → UnitProcedure → Operation → Phase, with
  ProcessParameter, and Batch as the hub that ties the procedure, material, work orders and quality together
- **ISA-95 Level 3 operations management (what)**: ProductDefinition, ProductRequest and ProductSegment
  for planning; WorkOrder and Personnel for execution; Material, MaterialLot and QualityResult for material and quality
- **Cognite Core Data Model (CDM)**: ISAAsset, ISATimeSeries and ISAFile, which most views link to for context

### Why the model is split into enterprise + search

| Module | Space | Role |
|--------|-------|------|
| `isa_manufacturing_extension` (this one) | `dm_dom_isa_manufacturing` | Owns containers, indexes and the CDM-implementing views. The durable contract. |
| `isa_manufacturing_extension_search` | `dm_sol_isa_manufacturing_search` | Maps the enterprise containers via `container:` + `containerPropertyIdentifier:` and re-declares the reverse relations between search views. Versions independently. |

1. **Containers are the durable contract.** Solution views map enterprise *containers* rather than
   `implements:`-ing enterprise *views*, so search can re-shape and re-version without forcing
   enterprise consumers to migrate.
2. **Reverse relations are declared per layer.** A reverse must point `through` a view in its own
   model, so both modules declare them: enterprise views reverse enterprise directs (for example
   `ISAAsset.equipment`, `ISAAsset.timeSeries`, `ISAAsset.files`, `ISAAsset.activities`), and the
   search views re-declare the same reverses against the search views.
3. **Same view externalIds in different spaces are intentional.** Both modules expose `ISAAsset`,
   `Equipment`, `WorkOrder`, … in their own spaces, so consumers see consistent names.
4. **Independent lifecycles.** `dm_enterprise_version` (enterprise) and `dm_search_version` (search)
   bump separately.

## Module Components

| Resource | Files | Identifier (default) |
|----------|-------|----------------------|
| Schema space | `data_modeling/enterprise.Space.yaml` | `{{ enterprise_space }}` (`dm_dom_isa_manufacturing`) |
| Instance space | `data_modeling/instance.Space.yaml` | `{{ instance_space }}` (`inst_isa_manufacturing`) |
| Containers | `data_modeling/containers/<Entity>.Container.yaml` (24) | PascalCase entity name |
| Views | `data_modeling/views/<Entity>.View.yaml` (26) | PascalCase entity name |
| Data model | `data_modeling/enterprise.DataModel.yaml` | `{{ enterprise_data_model_external_id }}` (`ISA_Manufacturing_DOM`) `{{ dm_enterprise_version }}` |
| Data set | `data_sets/dataset.DataSet.yaml` | `{{ dataset_external_id }}` (`ds_manufacturing_all`) |
| Location filter | `locations/enterprise.LocationFilter.yaml` | `{{ enterprise_location_filter_external_id }}` (`loc_manufacturing_all`) |
| Access groups | `auth/*.Group.yaml` | see below |

### Access groups

Persona-led groups, additive to the foundation `admin_all_*` / `producer_all_*` / `consumer_all_*`
groups. The search consumer group lives in `isa_manufacturing_extension_search`.

| File | Default name | Source ID variable | Purpose |
|------|--------------|--------------------|---------|
| `auth/admin.Group.yaml` | `admin_isa_all_dev` | `ISA_ADMIN_GROUP_SOURCE_ID` | Schema WRITE on enterprise and search spaces, data set owner, location filters |
| `auth/dom_producer.Group.yaml` | `producer_isa_dom_dev` | `ISA_DOM_PRODUCER_GROUP_SOURCE_ID` | Read schema, write instances in `{{ instance_space }}` |
| `auth/ingestion.Group.yaml` | `producer_isa_pp_dev` | `ISA_INGESTION_GROUP_SOURCE_ID` | Pipeline principal: read `{{ raw_database_isa }}`, run transformations/workflows, write instances |
| `auth/operator.Group.yaml` | `producer_isa_wf_dev` | `ISA_OPERATOR_GROUP_SOURCE_ID` | Run and monitor the workflow; no instance or schema WRITE |

Set the four `ISA_*_GROUP_SOURCE_ID` environment variables to the IdP group object IDs before
`cdf deploy`. Rename groups per environment in `config.<env>.yaml` (for example `admin_isa_all_prod`).

### Configuration

All variables live in `default.config.yaml`; override them under
`variables.modules.datamodels.isa_manufacturing_extension` in `config.<env>.yaml`.

| Variable | Purpose |
|----------|---------|
| `enterprise_space` | Schema space for containers, views and the data model |
| `search_space` | Search schema space (owned by the search module; scoped on the admin group) |
| `instance_space` | Instance space for all ISA nodes. The `common/cdf_project_foundation` setup wizard sets it to `inst_{site}_isa_manufacturing` |
| `enterprise_data_model_external_id` / `enterprise_data_model_name` | Data model id and display name |
| `dm_enterprise_version` | Version of enterprise views and the data model |
| `dataset_external_id` / `dataset_name` | Data set for lineage and access scoping |
| `enterprise_location_filter_external_id` / `_name` | Enterprise location filter |
| `search_location_filter_external_id` | Search location filter id (owned by the search module) |
| `*_group_name` / `*_source_id` | Access group names and IdP source IDs |
| `raw_database_isa` | Sample RAW database owned by `cdf_isa_data_dump`, scoped on the pp/wf groups |

Keep these shared values in sync when you override them:

- With `variables.modules.datamodels.isa_manufacturing_extension_search`: `enterprise_space`,
  `search_space`, `instance_space` and `search_location_filter_external_id`.
- With `variables.modules.sourcesystem.cdf_isa_data_dump`: `enterprise_space`, `instance_space`,
  `enterprise_data_model_external_id`, `dm_enterprise_version`, `dataset_external_id` and
  `raw_database_isa`.

## Deployment

### Prerequisites

- Cognite Toolkit ≥ 0.9.
- A Toolkit project with `cdf.toml` and valid credentials for the target CDF project.
- The `ISA_*_GROUP_SOURCE_ID` environment variables set (see [Access groups](#access-groups)).
- The `FDX_VIEW_SWITCHER` feature flag enabled for the CDF project (view switcher in Data Modeling).

### Adding to an existing Toolkit project

Add `datamodels/isa_manufacturing_extension` (and optionally `datamodels/isa_manufacturing_extension_search`
and `sourcesystem/cdf_isa_data_dump`) to your package's module list, or select the
**ISA 88/95 Manufacturing Data Model template** from the Data models package with `cdf modules add`.

### Deploy

```bash
cdf build -c config.dev.yaml
cdf deploy --dry-run
cdf deploy
```

Deploy order: this module → `isa_manufacturing_extension_search` (resolves the enterprise containers
from CDF) → `cdf_isa_data_dump`.

### Sample data

Install [`sourcesystem/cdf_isa_data_dump`](../../sourcesystem/cdf_isa_data_dump/README.md), upload its
RAW rows with `cdf data upload dir`, and run `wf_isa_all_to_manufacturing`. Remove the dump
module once real sources are connected — see [`SPEC.md`](SPEC.md).

## Module Structure

```
isa_manufacturing_extension/
├── module.toml
├── default.config.yaml
├── README.md
├── SPEC.md                              # adaptation contract (how to extend)
├── isa_data_model_views.svg             # views and relations diagram
├── auth/
│   ├── admin.Group.yaml
│   ├── dom_producer.Group.yaml
│   ├── ingestion.Group.yaml
│   └── operator.Group.yaml
├── data_modeling/
│   ├── enterprise.Space.yaml
│   ├── instance.Space.yaml
│   ├── enterprise.DataModel.yaml
│   ├── containers/<Entity>.Container.yaml   # 24
│   └── views/<Entity>.View.yaml             # 26
├── data_sets/
│   └── dataset.DataSet.yaml
└── locations/
    └── enterprise.LocationFilter.yaml
```

## Adapting this template

Read [`SPEC.md`](SPEC.md) before wiring the model to a real project. In short:

1. Inventory the demo surface (`cdf_isa_data_dump`) and decide which entities have a real source.
2. Set the instance space(s) from the derived domain (site, plant, access boundary) before the first
   production deploy — spaces are permanent.
3. Trim unused entities (container, view, data model entry, search view, transformation, workflow task, RAW table).
4. Add properties on the ISA containers while pre-production; after go-live, add them only on new
   extension containers. Never add properties to CDM/IDM containers or duplicate CDM properties.
5. Align the search views with every container you keep, rename, trim or add.

## Versioning policy

- `dm_enterprise_version` is the enterprise model version. Bump only on breaking enterprise view changes.
- Containers are **unversioned** and additive. Property removal or type/`list`/`usedFor` changes need
  a documented migration (export → recreate → re-ingest), not a version bump.
- The search model has its own `dm_search_version` and bumps independently.

## Upgrading from snake_case property names

Property identifiers now use camelCase, following the CDF naming convention (NC-04). This is a breaking change for projects that already deployed this module: CDF does not rename container properties, so `cdf deploy` adds the camelCase properties next to the old ones, and existing values stay in the old properties.

| Container | Old property | New property |
|-----------|--------------|--------------|
| `Area` | `area_type` | `areaType` |
| `Enterprise` | `enterprise_type` | `enterpriseType` |
| `EquipmentModule` | `module_class`, `capacity_unit` | `moduleClass`, `capacityUnit` |
| `ProcessCell` | `process_cell_type` | `processCellType` |
| `Unit` | `unit_class`, `capacity_unit` | `unitClass`, `capacityUnit` |

These view-only relation properties are renamed too, and they hold no data: `process_cells`, `quality_results`, `equipment_modules`, `control_module`, `product_definition`, `product_requests`, `material_lots`, `process_parameters`, `unit_procedures`. Each one becomes the camelCase form, for example `processCells`.

To migrate:

1. Update queries, GraphQL, and apps that use the old property names.
2. Run `cdf deploy`, then run the `wf_isa_all_to_manufacturing` workflow so the transformations fill the new properties. If you write to these properties from other sources, copy the old values to the new properties yourself.
3. The old properties stay in the containers, because CDF cannot delete a single container property. To remove them, delete the five containers above, run `cdf deploy` again, and rerun the workflow. Deleting a container deletes all its data, so do this only where the transformations are the only writers.

## Upgrading from an earlier template

This version also sets `usedFor: node` on every container, maps CDM fields (`Equipment.serialNumber`,
`Equipment.files`, `Personnel.name`, `Material.description`) from `cdf_cdm` instead of ISA containers,
removes unused container properties, renames the reverse relations `controlModule` → `controlModules`
and `productDefinition` → `productDefinitions`, and renames `ProductDefinition.version` to
`definitionVersion` (`version` is reserved). `WorkOrder` drops `plannedStartTime`, `plannedEndTime`,
`actualStartTime` and `actualEndTime` in favour of `scheduledStartTime`, `scheduledEndTime`, `startTime`
and `endTime` from `cdf_cdm:CogniteSchedulable`. The hierarchy containers (`Enterprise`, `Site`, `Area`,
`ProcessCell`, `Unit`, `EquipmentModule`) now require `cdf_cdm:CogniteAsset`: write the `ISAAsset` node
before the overlay. `Batch` drops the duplicate `procedure` reverse (use `procedures`), and the data model no
longer lists the CDM 3D and annotation views. CDF cannot remove or rename container properties in place: if you deployed an
earlier version, export the instances, delete the ISA views and containers, redeploy and re-ingest.


## Consumers

Update this list in the same PR that bumps `dm_enterprise_version`.

| Consumer | Pinned version | Owner | Notes |
|----------|---------------|-------|-------|
| `isa_manufacturing_extension_search` | — | this repo | Maps enterprise containers, not views, so it does not pin an enterprise view version. |
| `cdf_isa_data_dump` | v1 | this repo | Sample transformations write through `ISA_Manufacturing_DOM`. |
| _(add other consumers)_ | — | — | Atlas AI, Industrial Canvas, custom apps, etc. |

When deprecating an enterprise view, mark its `description` with `[DEPRECATED — replaced by …]` and
keep it deployed for at least 90 days.

## Key entities (views)

### ISA-95 Organizational Hierarchy (Levels 0-4)
- **Level 0 (Enterprise)**: `Enterprise` - Top-level organizational entity
- **Level 1 (Site)**: `Site` - Physical location where manufacturing operations are performed
- **Level 2 (Area)**: `Area` - Logical or physical grouping of process cells within a site
- **Level 3 (ProcessCell)**: `ProcessCell` - Collection of units that perform a specific manufacturing function
- **Level 4 (Unit)**: `Unit` - Basic equipment entity that can carry out one or more processing activities
- **Level 4 (EquipmentModule)**: `EquipmentModule` - Functional grouping of equipment within a unit
- **Equipment**: `Equipment` - Physical equipment used in manufacturing processes
- **ISAAsset**: `ISAAsset` - Generic asset entity for flexible asset hierarchy representation

### ISA-88 Procedural Model
- **Recipe**: `Recipe` - Master recipe defining manufacturing process steps and parameters
- **Procedure**: `Procedure` - Top-level procedural element that coordinates unit procedures
- **UnitProcedure**: `UnitProcedure` - Procedural element that defines operations for a specific unit
- **Operation**: `Operation` - Procedural element that groups phases for specific processing tasks
- **Phase**: `Phase` - Lowest level procedural element that performs specific processing activities
- **ControlModule**: `ControlModule` - Control module for equipment control logic

### ISA-95 Level 3 Production Management
- **ProductDefinition**: `ProductDefinition` - Definition of the product process and resources (ISA-95 Level 3). Represents the master definition for how products are manufactured, including process requirements, resource allocation, and production specifications. Product definitions link to Units (ISA-95 Level 4) and contain ProductSegments that define specific production activities.
- **ProductRequest**: `ProductRequest` - Request to produce specific quantities of products (ISA-95 Level 3). Represents actual production orders or requests that reference ProductDefinitions. Product requests specify quantities, priorities, due dates, and link to WorkOrders for execution. They bridge the gap between production planning (ISA-95 Level 3) and execution (ISA-88 Batch Control).
- **ProductSegment**: `ProductSegment` - Segment of the product process and resources (ISA-95 Level 3). Represents discrete segments within a product definition that define specific production activities, resource requirements, and process parameters. Product segments contain requirements such as temperature, pressure, flow rate, pH, and time requirements. They link to ProcessParameters for control and monitoring, and connect to ISATimeSeries for process data acquisition.

### Execution and Production Management
- **Batch**: `Batch` - Specific instance of a production run executed according to a recipe (ISA-88). Batches represent actual production executions and link to Recipes (ISA-88 procedural model), WorkOrders (ISA-95 Level 3 work management), and Sites (ISA-95 Level 1 organizational hierarchy). Batches track execution lifecycle from initiation through completion.
- **WorkOrder**: `WorkOrder` - Work order for manufacturing execution (ISA-95 Level 3). Work orders represent specific work instructions that can be used for both production activities (linked to ProductRequests) and maintenance activities (linked to Equipment). They implement `CogniteActivity` and link to ISATimeSeries for process data, Equipment for equipment context, and Personnel for assignment tracking.

### Quality and Process Data
- **QualityResult**: `QualityResult` - Quality test results and inspection data. Links to Batches for batch-level quality tracking and supports quality assurance and regulatory compliance.
- **ProcessParameter**: `ProcessParameter` - Process parameter definitions (ISA-88). Defines parameters that need to be controlled or monitored during batch execution, including target values, min/max limits, and units of measure. ProcessParameters link to Phases (ISA-88 procedural elements) and ProductSegments (ISA-95 Level 3 production segments), enabling both procedural and production-level parameter tracking.

### Supporting Entities
- **Material**: `Material` - Master material definition used in manufacturing. Links to Recipes (ISA-88) and Batches (ISA-88) for material traceability and production planning.
- **MaterialLot**: `MaterialLot` - Specific lot or batch of material. Enables lot-level tracking and traceability for batch manufacturing and quality control.
- **Personnel**: `Personnel` - Person involved in manufacturing operations. Links to WorkOrders for work assignment and personnel performance tracking.
- **ISATimeSeries**: `ISATimeSeries` - Time series data linked to ISA entities. Implements `CogniteTimeSeries` and provides process data acquisition for ISA-95 assets, ISA-88 phases, ISA-95 product segments, and work orders. ISATimeSeries enables real-time and historical process data collection, supporting condition monitoring, performance analysis, and predictive maintenance.
- **ISAFile**: `ISAFile` - File attachments linked to ISA entities. Provides document management for ProductDefinitions, ProductRequests, ProductSegments, and other ISA entities, supporting comprehensive documentation and compliance requirements.

## ISA-95/ISA-88 Modeling Conventions and Relationships

### ISA-95 Hierarchy Levels
The model follows the ISA-95 standard hierarchy:
- **Level 0**: Enterprise (business organization) - Top-level organizational entity
- **Level 1**: Site (physical location) - Physical location where manufacturing operations are performed
- **Level 2**: Area (logical grouping within site) - Logical or physical grouping of process cells
- **Level 3**: ProcessCell (collection of units) - Collection of units performing specific manufacturing functions
- **Level 4**: Unit, EquipmentModule, Equipment (production equipment) - Basic equipment entities that carry out processing activities

**ISA-95 Level 3 Production Management** (separate from organizational hierarchy):
- **ProductDefinition**: Master definition of product processes and resources
- **ProductRequest**: Production orders/requests for specific quantities
- **ProductSegment**: Discrete segments within product definitions defining production activities

### ISA-88 Procedural Model
The model follows the ISA-88 procedural hierarchy:
- **Recipe**: Master recipe containing procedures - defines manufacturing process steps and parameters
- **Procedure**: Top-level procedural element coordinating unit procedures
- **UnitProcedure**: Procedural element defining operations for specific units
- **Operation**: Procedural element grouping phases for specific processing tasks
- **Phase**: Lowest level procedural element performing specific processing activities
- **ControlModule**: Control module for equipment control logic

### Integration Between ISA-95 and ISA-88 Hierarchies

The data model integrates ISA-95 organizational hierarchy with ISA-88 procedural model through several key relationships:

#### 1. Organizational to Procedural Integration
- **Unit (ISA-95 Level 4) ↔ Recipe (ISA-88)**: Units are the physical equipment where recipes are executed. Recipes reference Units through ProductDefinitions, linking procedural control to physical equipment.
- **Equipment (ISA-88) ↔ Unit (ISA-95 Level 4)**: Equipment entities link to Units, connecting ISA-88 equipment model to ISA-95 organizational hierarchy.
- **Batch (ISA-88) ↔ Site (ISA-95 Level 1)**: Batches execute at specific Sites, providing organizational context for batch execution.

#### 2. Production Management Integration
- **ProductDefinition (ISA-95 Level 3) ↔ Unit (ISA-95 Level 4)**: Product definitions specify which Units are used for production, linking production planning to organizational hierarchy.
- **ProductRequest (ISA-95 Level 3) ↔ WorkOrder (ISA-95 Level 3)**: Product requests generate WorkOrders for execution, connecting production planning to work management.
- **ProductRequest (ISA-95 Level 3) ↔ Batch (ISA-88)**: Product requests can be executed as Batches, linking ISA-95 production planning to ISA-88 batch execution.
- **ProductSegment (ISA-95 Level 3) ↔ ProcessParameter (ISA-88)**: Product segments define process requirements that map to ProcessParameters, connecting production planning to procedural control.

#### 3. Process Data Integration
- **ProcessParameter (ISA-88) ↔ Phase (ISA-88)**: ProcessParameters are associated with Phases for procedural control during batch execution.
- **ProcessParameter (ISA-88) ↔ ProductSegment (ISA-95 Level 3)**: ProcessParameters also link to ProductSegments for production-level parameter tracking.
- **ISATimeSeries ↔ Multiple Entities**: Time series data links to:
  - **ISAAsset** (ISA-95): Asset-level process data
  - **Equipment** (ISA-88): Equipment-level sensor data
  - **Phase** (ISA-88): Phase-level execution data
  - **ProductSegment** (ISA-95 Level 3): Production segment-level data
  - **WorkOrder** (ISA-95 Level 3): Work execution data

### Time Series and Process Data Integration

#### CDF TimeSeries Integration
The `ISATimeSeries` entity implements `CogniteTimeSeries` from the CDF Common Data Model, providing seamless integration with CDF's time series infrastructure:

- **Process Data Acquisition**: ISATimeSeries enables real-time and historical process data collection from sensors, control systems, and equipment
- **Multi-Entity Linking**: Time series can be linked to multiple ISA entities simultaneously:
  - **ISA-95 Assets**: For asset-centric process monitoring and condition monitoring
  - **ISA-88 Phases**: For phase-level batch execution tracking
  - **ISA-95 ProductSegments**: For production segment-level process monitoring
  - **WorkOrders**: For work execution performance tracking
  - **Equipment**: For equipment-level sensor data and performance metrics

- **ProcessParameter Relationship**: ProcessParameters define what should be monitored (target values, limits, units), while ISATimeSeries provides the actual measured values. This separation enables:
  - Recipe-level parameter definitions (ProcessParameters)
  - Actual execution data collection (ISATimeSeries)
  - Comparison of actual vs. target values for quality control and process optimization

#### ProcessParameter and Time Series Workflow
1. **Definition Phase**: ProcessParameters are defined in Recipes or ProductDefinitions, specifying target values, min/max limits, and units
2. **Execution Phase**: During Batch execution or ProductSegment execution, ISATimeSeries collect actual process values
3. **Analysis Phase**: Actual values from ISATimeSeries can be compared against ProcessParameter targets for:
   - Quality control and compliance
   - Process optimization
   - Deviation analysis
   - Performance metrics

### Work Order Types and Relationships

WorkOrders serve multiple purposes in the manufacturing domain:

#### 1. Production Work Orders
- **ProductRequest → WorkOrder**: Product requests generate WorkOrders for production execution
- **WorkOrder → Batch**: Work orders can execute Batches, linking ISA-95 work management to ISA-88 batch execution
- **WorkOrder → Equipment**: Work orders specify which Equipment is used for production
- **WorkOrder → ISATimeSeries**: Work orders link to time series for execution performance tracking

#### 2. Maintenance Work Orders
- **WorkOrder → Equipment**: Maintenance work orders target specific Equipment for repair, inspection, or calibration
- **WorkOrder → ISAAsset**: Work orders link to ISA Assets for asset-centric maintenance tracking
- **WorkOrder → Personnel**: Work orders assign Personnel for work execution

#### 3. Work Order as Activity
WorkOrders implement `CogniteActivity`, enabling:
- Activity-based queries and reporting
- Integration with CDF's activity tracking infrastructure
- Time-based work execution analysis
- Resource utilization tracking

### Relationship Patterns
- **Direct relationships**: Use `source` property to reference parent entities (e.g., Unit → ProcessCell, Phase → Operation)
- **Reverse relationships**: Use `through` with `identifier` to create reverse navigation (e.g., Batch → Procedures, ProductRequest → ProductDefinitions)
- **Multi-reverse relationships**: Use `connectionType: multi_reverse_direct_relation` for collections (e.g., Recipe → Batches, ProductSegment → ProcessParameters)
- **Cross-hierarchy relationships**: Entities from different hierarchies can reference each other (e.g., ProductDefinition → Unit, Batch → Site, WorkOrder → Equipment)

## Data Flow and Relationship Examples

### Production Planning to Execution Flow

The following example illustrates how ISA-95 Level 3 production management integrates with ISA-88 batch execution:

1. **ProductDefinition** (ISA-95 Level 3) defines:
   - Product process requirements
   - Unit assignments (ISA-95 Level 4)
   - ProductSegments with process requirements (temperature, pressure, flow rate, etc.)

2. **ProductRequest** (ISA-95 Level 3) is created:
   - References ProductDefinition
   - Specifies quantity, priority, due date
   - Links to Unit for production location

3. **WorkOrder** (ISA-95 Level 3) is generated:
   - Created from ProductRequest
   - Links to Equipment for execution
   - Assigns Personnel for work execution

4. **Batch** (ISA-88) executes:
   - References Recipe (ISA-88 procedural model)
   - Executes Phases (ISA-88) with ProcessParameters
   - Links to WorkOrder for work management context
   - Links to Site (ISA-95 Level 1) for organizational context

5. **ISATimeSeries** collects:
   - Process data from Equipment during Phase execution
   - Links to Phase, ProductSegment, WorkOrder, and Equipment
   - Provides actual values for comparison with ProcessParameter targets

### Process Parameter and Time Series Example

**Scenario**: Monitoring temperature during a batch production phase

1. **ProcessParameter** defines:
   - Parameter name: "Reactor Temperature"
   - Target value: 75°C
   - Min value: 70°C
   - Max value: 80°C
   - Unit of measure: °C
   - Links to Phase (ISA-88) and ProductSegment (ISA-95 Level 3)

2. **ISATimeSeries** collects:
   - Actual temperature measurements from sensor
   - Links to Phase, ProductSegment, Equipment, and WorkOrder
   - Provides time-stamped temperature values

3. **Analysis**:
   - Compare ISATimeSeries actual values against ProcessParameter target
   - Detect deviations outside min/max limits
   - Generate quality reports and compliance documentation

### Work Order Types Example

**Production Work Order**:
- Created from ProductRequest
- Links to Equipment for production execution
- Generates Batch for ISA-88 execution
- Links to ISATimeSeries for performance tracking
- Assigns Personnel for work execution

**Maintenance Work Order**:
- Targets Equipment for repair or inspection
- Links to ISAAsset for asset context
- Links to ISATimeSeries for condition monitoring data
- Assigns Personnel for maintenance execution
- Tracks planned vs. actual start/end times

### Cross-Hierarchy Navigation Examples

**From ProductDefinition to Batch Execution**:
```
ProductDefinition → ProductRequest → WorkOrder → Batch → Phase → ProcessParameter
```

**From ISA-95 Organizational to ISA-88 Procedural**:
```
Site → Unit → Equipment → Phase → ProcessParameter → ISATimeSeries
```

**From Production Planning to Process Data**:
```
ProductSegment → ProcessParameter → Phase → ISATimeSeries
```

**From Work Management to Execution**:
```
WorkOrder → Equipment → Phase → Batch → Recipe
```

## Standards References

- **ISA-95**: ANSI/ISA-95.00.01-2010 - Enterprise-Control System Integration Part 1: Models and Terminology
- **ISA-88**: ANSI/ISA-88.00.01-2010 - Batch Control Part 1: Models and Terminology

For more information about these standards, visit:
- [ISA-95 Standard](https://www.isa.org/standards-and-publications/isa-standards/isa-95)
- [ISA-88 Standard](https://www.isa.org/standards-and-publications/isa-standards/isa-88)

## Support

For issues, questions, or contributions, open an issue or pull request in the
[cognitedata/library](https://github.com/cognitedata/library) repository.
