# Contextualization Quality Dashboard: backend

The backend of the Contextualization Quality Dashboard: a scheduled workflow that measures how well a CDF
project's data is contextualised and stores the results as an immutable run log.

## Overview

The dashboard needs numbers: for each dimension (asset hierarchy, equipment, time series, maintenance, files,
annotations, 3D), how many items are linked and how many are not. Counting that over millions of instances takes
more than one function call, so this module counts in parallel, writes raw counts to a Records stream, and lets the
dashboard divide them.

**This module is half of the solution.** The app that shows the results is
[`tools/apps/context_quality_dashboard`](../../tools/apps/context_quality_dashboard/README.md). It also holds the
description of what the dashboard shows and what every metric means. **Deploy this module first, then the app.**

```
workflow (daily) -> function (plan, shards, finalize, export) -> Records stream -> dashboard app
```

## Module Components

| Resource | What it is |
|---|---|
| Function `fn_context_quality_metrics` | Reads the Core and maintenance views, counts them, writes the run |
| Workflow `wf_context_quality_metrics` + schedule trigger | `plan`, then one task per shard in parallel, `finalize`, then `export`. Runs daily at 04:00 UTC |
| Stream `context_quality_metrics` | The Records stream that holds the run log (append-only) |
| Container and view `ContextQualityRelationship`, two spaces | Schema space for the definitions, instance space for the rows |
| Data set `ds_context_quality` | Holds the function code and the Excel files of unlinked items |
| Groups `producer_context_quality_function_dev`, `consumer_context_quality_dashboard_dev` | The workflow identity (reads data, writes records) and the dashboard readers (read only) |

How it works, the run log format and every option are in [`REFERENCE.md`](REFERENCE.md).

## Deployment

### Install with an AI assistant

The module ships a skill that walks you through the steps below (backend and app) as a short interview:
[`skills/context-quality-install`](skills/context-quality-install/SKILL.md). After `cdf modules add`, either copy that
folder to `.cursor/skills/` or `.claude/skills/` in your Toolkit project, or tell the agent "follow
`<org_dir>/modules/dashboards/context_quality/skills/context-quality-install/SKILL.md`". It asks before every deploy
and never reads your secrets. The `skills/` folder is not a Toolkit resource; `cdf build` ignores it.

### Prerequisites

- A CDF project where the **Records and Streams services are available**. The deploy creates a stream, and the function
  writes the run log to it as records. If the stream cannot be created, ask Cognite to enable these services for the
  project before going on. Cognite Functions and Data workflows must be available as well.
- Cognite Toolkit 0.8 or later, and a Toolkit project with a `cdf.toml`.
- The `record_views` alpha flag in `cdf.toml` (the containers are record containers):

  ```toml
  [alpha_flags]
  record_views = true
  ```

- A deploying identity with `dataModelsAcl` and `streamsAcl` (plus the usual Toolkit access to groups, data sets,
  functions and workflows).
- Two identity-provider groups (function and dashboard users) and a client in the function group, for the schedule.

### Step 1: Add the module

```bash
cdf modules init .      # in a new project; otherwise: cdf modules add .
```

Select **Contextualization Quality Dashboard** > **Contextualization Quality Dashboard Backend**. Toolkit adds `context_quality` to
your `config.<env>.yaml`.

The module is also part of the **Foundation Deployment Pack** (`dp:foundation`): select it there, together with the
app, if you set up the project from that pack. The Foundation setup wizard does not configure this module, so do
Steps 2 and 3 below either way. The Foundation pack's build and deploy
([its Steps 4–5](../../common/cdf_project_foundation/README.md#step-4--build-and-validate-with-a-dry-run)) replace
Step 4 here; then do [Step 5 below](#step-5-run-it-once-and-check) (run it once). The backend deploys with the Toolkit
first; the app deploys separately with the apps CLI.

### Step 2: Set the environment values

Add to `.env` (nothing secret is stored in the module):

| Variable | What |
|---|---|
| `CQ_FUNCTION_GROUP_SOURCE_ID` | IdP id of the group whose members get the function group's access |
| `CQ_DASHBOARD_GROUP_SOURCE_ID` | IdP id of the group of dashboard users |
| `CQ_FUNCTION_CLIENT_ID`, `CQ_FUNCTION_CLIENT_SECRET` | Client the schedule runs as. It must be a member of the function group |

### Step 3: Configure `config.<env>.yaml`

Only these need attention; the rest have working defaults (full list in [`REFERENCE.md`](REFERENCE.md#variables)).

| Variable | Set it to |
|---|---|
| `metricsSourceSpaces` | `cdf_cdm`, `cdf_idm` **plus the instance spaces that hold your assets, equipment, time series, files and so on**. The function can only read these |
| `metricsFacilityNames` | Optional display names, `'{"<space>": "<name>"}'` |
| `metricsTieringEnabled`, `metricsTierByTypeCode` | Optional importance tiers, off by default |
| `metricsExclusionRules` | Optional rules that take entities out of the measurement, as JSON text (default `'[]'`). See [`REFERENCE.md`](REFERENCE.md#exclusion-rules) |
| `metricsWorkflowSchedule` | Cron for the daily run (default `0 4 * * *`, UTC) |
| `metricsStreamTemplate` | Stream template, default `BasicArchive`. **Cannot be changed after the stream exists** |

**Where the variables are.** After Step 1 your `config.<env>.yaml` holds every variable of the module, each with its
default, under `variables.modules.dashboards.context_quality` (the path of the module's folder). Toolkit copies them from
`default.config.yaml` when it adds the module, but it does **not** read that file when it builds: a variable that is
missing from your config file is reported as unresolved, and `cdf build` stops. When you update the module, run
`cdf modules add` again: it adds the variables your config lacks and keeps the values you have set.

Change these values in that block (everything else can stay as it is):

```yaml
variables:
  modules:
    dashboards:
      context_quality:
        # Required: the spaces that hold your entities. The function can read only these.
        metricsSourceSpaces:
          - cdf_cdm
          - cdf_idm
          - <your-instance-space>
        # Optional. These are the defaults, shown so you know where to change them.
        metricsWorkflowSchedule: "0 4 * * *"
        metricsWorkflowScheduleTimezone: UTC
        metricsFacilityNames: '{"<your-instance-space>": "<Display name>"}'
        metricsTieringEnabled: false
```

The identity-provider values (`CQ_FUNCTION_GROUP_SOURCE_ID` and the others from Step 2) are read from `.env` by the
module's defaults, so they do not go into this file.

The names the dashboard needs to know are `metricsStreamExternalId`, `metricsSchemaSpace`, `metricsWorkflowExternalId` and
`metricsWorkflowVersion`. Keep the defaults, or copy your values into the dashboard's `.env.local`.

> **Data-modeling-only project?** Function code is then stored in a space, so add `space: <your function space>` to
> `functions/context_quality.Function.yaml`. See [`REFERENCE.md`](REFERENCE.md#data-modeling-only-projects-name-the-function-space).

> **Backend already deployed?** Set the variables to the existing names and stream template, and check that the dry
> run shows the containers, views and stream as unchanged. Never recreate the stream. If you are upgrading from a
> version before exclusion rules, add `metricsExclusionRules: '[]'` to your `config.<env>.yaml`, or `cdf build` stops
> with an unresolved variable.

### Step 4: Build and deploy

```bash
cdf build
cdf deploy --dry-run
cdf deploy
```

### Step 5: Run it once and check

The first scheduled run follows the next trigger time. To get data now, start the workflow in Fusion (**Data
management > Data workflows > `wf_context_quality_metrics` > Run**) with the input `{"extraLinks": [], "scope": "all", "planning": {}}`. To make shards smaller for one run (a shard timed out), put
`{"shardTargetEntities": 25000}` in `planning`.
Or start it from the dashboard: open the app, press **Run setup** on its first-run screen, then **Start run** in the
dialog (see
["Start a run"](../../tools/apps/context_quality_dashboard/README.md#start-a-run)). The dashboard does not start runs by itself.

A run is done when its last task, `finalize`, succeeds. Only then does the dashboard show it; a failed run is never
shown and the previous one stays current. Then deploy the
[dashboard app](../../tools/apps/context_quality_dashboard/README.md) and give your users the dashboard group.

### Step 6 (optional): Measure your own links and rules

A **run config file** tells a run which links of your data model to measure, and which entities to leave out. You
upload it on the dashboard's Configuration page, then choose what a run uses in **Run setup**. The daily schedule never
uses it. The file has two sections: `models` (a `space:externalId:version` model with the `View.property` links to
count; each must be a direct relation) and `exclusionRules` (see [`REFERENCE.md`](REFERENCE.md#exclusion-rules)). How a
run uses it is in [`REFERENCE.md`](REFERENCE.md#running-with-a-config-file).

There is one complete example for each data model of the Foundation Deployment Pack in [`examples/`](examples/). Start
from the one that matches your model and change the rules to your own:

| Data model | Example file | Model | Add to `metricsSourceSpaces` |
|---|---|---|---|
| Cognite Core Data Model (Foundation with no data model module selected) | [`run-config.cdm.yaml`](examples/run-config.cdm.yaml) | `cdf_cdm:CogniteCore:v1` | the project's instance spaces (see below) |
| ISA Manufacturing (`isa_manufacturing_extension`) | [`run-config.isa.yaml`](examples/run-config.isa.yaml) | `dm_dom_isa_manufacturing:ISA_Manufacturing_DOM:v1` | the project's instance spaces (see below) |
| CFIHOS Oil and Gas (`cfihos_oil_and_gas_extension`) | [`run-config.cfihos.yaml`](examples/run-config.cfihos.yaml) | `dm_dom_oil_and_gas:dm_oil_and_gas_domain_model:v1` | the project's instance spaces (see below) |

Which instance spaces to add depends on how the project was set up. A project set up with the Foundation wizard has its
own names (`inst_{site}_isa_manufacturing`, `inst_{site}_cfihos_oil_and_gas`, `sp_{site}_instances`, and one space per
extractor), so do not type them: use the list `variables.modules.cdf_project_foundation.instanceSpaces` in
`config.<env>.yaml`, which the wizard wrote. `inst_isa_manufacturing` and `inst_cfihos_oil_and_gas` are the data model
modules' defaults, for a project that was not set up with the wizard.

The model line is the module's default. If you changed the model's space, external id or version when you deployed it,
change it in the file too. Excerpts of each example, to show the shape:

```yaml
# run-config.cdm.yaml
models:
  - model: cdf_cdm:CogniteCore:v1
    links:
      - CogniteAsset.parent
      - CogniteEquipment.equipmentType
exclusionRules:
  - label: Test assets
    appliesTo: assets
    field: name
    operator: startsWith
    value: TEST-
```

```yaml
# run-config.isa.yaml
models:
  - model: dm_dom_isa_manufacturing:ISA_Manufacturing_DOM:v1
    links:
      - ISAAsset.parent
      - Equipment.asset
exclusionRules:
  - label: Cancelled and draft work orders
    appliesTo: WorkOrder
    field: workStatus
    operator: in
    value: [Cancelled, Draft]
```

```yaml
# run-config.cfihos.yaml
models:
  - model: dm_dom_oil_and_gas:dm_oil_and_gas_domain_model:v1
    links:
      - Tag.parent
      - WorkOrder.mainAsset
exclusionRules:
  - label: Completed notifications
    appliesTo: Notification
    field: systemStatusCode
    operator: includes
    value: NOCO
```

> **Notes**
> - A link must be a **direct relation**. A property that only lists what points at the view (for example
>   `Equipment.timeSeries` in ISA and CFIHOS) is a reverse relation and cannot be measured.
> - A rule can name a view of the file in `appliesTo` (`WorkOrder` above) only when a link of the file names that view.
> - A rule on a built-in kind (`assets`, `timeSeries`, ...) takes entities out of that kind's own measurement. It changes
>   the counts of a link only when the link's view is that kind's Core view (`CogniteAsset`, `CogniteEquipment`,
>   `CogniteTimeSeries`, `CogniteFile`: the CogniteCore example). For any other view, such as ISA's or CFIHOS's, name the
>   view in `appliesTo`, and write one rule for the kind and one for the view to cover both.
> - The values in the examples (`TECO`, `NOCO`, the `sim_` prefix, the dates) show the shape. Use your own.
> - `cdf build` lists the files in `examples/` as "orphan YAML files". They are not deployed; the warning is harmless.
> - The run reads the model's views as the person who starts it, not as the function's group, which can read only
>   `cdf_cdm`, `cdf_idm` and the module's schema space. That person needs `dataModelsAcl` read on the model's space
>   (`dm_dom_isa_manufacturing` or `dm_dom_oil_and_gas`) as well as the access in Step 5.

## Module Structure

```
context_quality/
├── auth/                  # function group and dashboard-users group
├── data_modeling/         # spaces, container, view
├── data_sets/
├── examples/              # run config files, one for each data model of the Foundation pack
├── functions/
│   ├── context_quality.Function.yaml
│   └── fn_context_quality_metrics/   # handler.py, cq/, tests
├── skills/                # AI install skill (not deployed)
├── streams/
├── workflows/             # workflow, version, schedule trigger
├── default.config.yaml    # all variables and their defaults
├── module.toml
├── README.md
└── REFERENCE.md           # how it works, run log format, every option
```

Function tests: `uv run pytest modules/dashboards/context_quality/functions/fn_context_quality_metrics/ --rootdir=. -q`

## Support

- The dashboard that reads this backend: [`tools/apps/context_quality_dashboard`](../../tools/apps/context_quality_dashboard/README.md).
- Change the container and view only additively (a deployed property keeps its definition; new ones are optional).
- Toolkit help: [docs.cognite.com](https://docs.cognite.com) or `#topic-deployment-packs` on Slack.
