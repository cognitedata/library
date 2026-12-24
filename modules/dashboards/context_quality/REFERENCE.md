# Contextualization Quality Dashboard: backend reference

The full reference for the backend: how it works and every option. For installing it, start with [`README.md`](README.md).

## Overview

This module deploys the storage side of the Context Quality Dashboard's Records & Streams backend: an
**immutable run log** that a metrics function appends to and the dashboard reads. It is a separate module from
`dashboards/context_quality` (the Streamlit dashboard with flat-JSON metric storage), so the two can be developed
and deployed independently.

The module owns two things:

- **The deployment**: the schema space, the instance space, two record containers, two views, the Records stream and
  the metrics function with its data set, all with configurable names.
- **The run log**: what the function writes to the stream and the dashboard reads (see "The run log" below). The two
  container definitions in `data_modeling/` are the source of truth for its properties.

### The run log

Every record is a row of the container `ContextQualityRelationship`. Its `externalId` is `{runId}:{rowKey}` in the instance space, and `rowKind` says what it
is:

| `rowKind` | What it holds | Row key |
|---|---|---|
| `run` | The run's `started` marker and, last, its `complete` marker (with `rowsWritten` and `warnings`) | `run:started`, `run:complete` |
| `aggregate` | Counts of one metric for one facility, tier, division, discipline, owner and sub-key | `agg:` |
| `exclusion` | How many entities were excluded, per category | `excl:` |
| `drilldown` | One entity that has a gap, capped per metric and space | `drill:` |
| `classification` | Counts per type, class or category | `cls:` |
| `extraLink`, `extraLinkGap` | Counts for the links of a configuration file, and the instances without the link | `xlink:`, `xgap:` |
| `linkBreakdown` | One bucket of a link's breakdown (see "Breaking a link down"): `metricId` is the link's property, `dimensionId` is `model/View`, `subKey` the property split by, `entityLabel` the bucket and `entityId` its place in the order | `xbrk:` |
| `location` | A location filter that can be used as a scope: its name, parent and the facilities it covers | `loc:` |
| `exclusionRule` | One exclusion rule of the run (only when the run has rules): the rule as written (`ruleDefinition`), whether it applied or was skipped and why, where it came from (`source`: `deployment` or `file`), and for an applied rule the `kind` of entity it resolved to. It has no count; the counts are in the `exclusion` rows of the same category, `rule:<label>` | `rule:` |
| `runPart` | What one parallel piece of a run reports to `finalize`; read only by the function | `part:` |

Rows are raw counts, never percentages. Nothing is ever updated or deleted by the backend, and new properties are only
ever added as optional ones, so an older run stays readable.

### Design in one paragraph

A run writes a `run:started` marker, then its `aggregate`, `exclusion`, `drilldown` and `classification` rows, and **last** a `run:complete` marker. "Current" means the latest run
with a `complete` marker; earlier complete runs are the history. Rows are raw counts, never percentages: a consumer
sums the rows for the scope the user picked and divides. Nothing is ever updated or deleted by the backend.

### Status

| Part | Status |
|---|---|
| Schema, views and stream (this module) | Done; deployed and run on a test deployment |
| Metrics function (`fn_context_quality_metrics`) | Done: plan, parallel shards and batches, finalize, the Excel files of unlinked items and location filters, run end to end on a test deployment |
| Workflow | Done; run on a test deployment |
| Schedule trigger and the two access groups | Done in source and validated by `cdf build`; **not yet deployed**. They need identity-provider inputs (see "Deployment inputs") |

The two container external ids are fixed by the run log and are **not** variables.

### Variables

| Variable | Default | What |
|---|---|---|
| `metricsSchemaSpace` | `sp_context_quality_metrics` | the space of the run-log containers and views |
| `metricsInstanceSpace` | `sp_dat_context_quality_metrics` | the space the run records are written to |
| `metricsVersion` | `v1` | the view version |
| `metricsStreamExternalId` | `context_quality_metrics` | the Records stream |
| `metricsStreamTemplate` | `BasicArchive` | the stream template; it cannot be changed after the stream is created |
| `metricsFunctionExternalId` | `fn_context_quality_metrics` | the function; its folder under `functions/` is named after it |
| `metricsDatasetExternalId` | `ds_context_quality` | the data set of the function's code and of the Excel files of unlinked items |
| `metricsWorkflowExternalId`, `metricsWorkflowVersion` | `wf_context_quality_metrics`, `v1` | the workflow |
| `metricsTriggerExternalId` | `wf_context_quality_metrics_schedule` | the schedule trigger |
| `metricsWorkflowSchedule`, `metricsWorkflowScheduleTimezone` | `0 4 * * *`, `UTC` | when the trigger starts a run |
| `metricsFunctionGroupName`, `metricsDashboardGroupName` | `producer_context_quality_function_dev`, `consumer_context_quality_dashboard_dev` | the access groups |
| `metricsSourceSpaces` | `cdf_cdm`, `cdf_idm` | the spaces the function may read; add the facility instance spaces |
| `metricsFunctionGroupSourceId`, `metricsDashboardGroupSourceId`, `metricsFunctionClientId`, `metricsFunctionClientSecret` | `${CQ_FUNCTION_GROUP_SOURCE_ID}`, `${CQ_DASHBOARD_GROUP_SOURCE_ID}`, `${CQ_FUNCTION_CLIENT_ID}`, `${CQ_FUNCTION_CLIENT_SECRET}` | environment values; **required**, see "Deployment inputs" |
| `metricsExclusionRules` | `'[]'` | exclusion rules for every run, as JSON text; see "Exclusion rules" |
| `metricsFacilityNames`, `metricsTierByTypeCode`, `metricsDefaultOwners`, `metricsOwnerPrefixRules`, `metricsExclusions` | empty | the project's rules, as JSON text (Toolkit reads a mapping-valued variable as a namespace, so a mapping or list is written as a string such as `'{"pump": 1}'`) |
| `metricsTieringEnabled` | `false` | tiering is off by default; set `true` together with `metricsTierByTypeCode` to turn it on |
| `metricsDivisionTagPrefix`, `metricsRetiredTag`, `metricsFreshnessDays`, `metricsMaxDepth` | `""`, `""`, `30`, `8` | the project's settings |
| `metricsExportRetentionDays` | `30` | how many days the Excel files of unlinked items of a run stay in Files |
| `metricsMaxShards`, `metricsShardTargetEntities`, `metricsShardTargetTimeSeries`, `metricsMaxConcurrentShards` | `150`, `100000`, `20000`, `2` | how a run is divided into parallel function calls, and how many run at once (see "Running in parallel shards") |

A deployment that needs other names sets them in its own `config.<env>.yaml`. Nothing in the function or the workflow
falls back to a name that is not passed to it.

### The metrics function

`functions/fn_context_quality_metrics/` reads the contextualization data (Core and maintenance views, diagram
annotations), counts it at the lowest reporting level and appends one run to the stream. Its actions:

| Action | What it does |
|---|---|
| `plan`, `compute_shard`, `compute_batch`, `finalize` | A run in parallel pieces, as the workflow runs it (see "Running in parallel shards") |
| `export` | Builds the Excel files of every unlinked item of a run (see "The Excel files of unlinked items") |
| `compute_metrics` | Computes and writes a whole run in one call, for small projects and comparison: a `started` marker, the rows, then the `complete` marker last. With `"dry_run": true` it computes and returns counts, and writes nothing; add `"return_rows": true` to get the aggregate, exclusion and classification rows back |
| `validate` | Computes and returns totals per metric. Never writes |

`compute_metrics` also takes `extraLinks` in the payload: a list of `{"model": "space:externalId:version", "links":
["View.property", ...]}`. Each link must be a direct relation of a view in that model. The run counts, per facility, the
instances of the view that have it set and writes them as `extraLink` rows, next to the built-in
metrics, which do not change. The spaces of the models named in the file are added to the Core facilities, so a model whose instances
live in spaces with no Core entity is still counted. A name the model does not have fails the run before anything is written.

### Breaking a link down

A model of the config file can also list `breakdowns`: the coverage of one of its links, split by the values of another
property of the same view. The entry travels in `extraLinks` as it is written.

```yaml
models:
  - model: my_space:MyModel:v1
    links: [Sensor.assets]
    breakdowns:
      - link: Sensor.assets
        by: Sensor.plant              # text: one bucket per value
        top: 10                       # optional, default 20: the dashboard shows the biggest 10 and groups the rest as "Other"
      - link: Sensor.assets
        by: Sensor.sampleRate         # a number: the ranges between the thresholds
        boundaries: [10, 100]         # < 10, 10 to < 100, ≥ 100
      - link: Sensor.assets
        by: Sensor.commissioned       # a datetime: the ranges between the dates
        boundaries: ["2020-01-01", "2024-01-01"]
```

- `link` is one of the model's `links`; `by` is a property of the same view that holds one value (text, number or
  timestamp), not a relation and not a list. A link can be split by several properties, but not by the same property
  twice: a repeated link and `by` is refused.
- Text is split by value and takes no `boundaries`. A number or a datetime needs `boundaries`, all numbers or all dates,
  in strictly ascending order, and the run checks them against the type of the property before it reads anything. A
  value on a boundary belongs to the range that starts there.
- An instance with no value for `by` is counted in `(not set)`, last. Text buckets come biggest first, then `Other`.
- The function counts every text value and writes each bucket with an identity apart from its label (`v:<value>`,
  `r:<index>` for a range, `s:notset`); a text bucket also carries `top`. A facility that is cut into batches therefore
  adds up exactly: the dashboard combines the batches by identity, keeps the `top` biggest values of the slice it shows,
  and groups the rest as `Other`. A real value that reads "Other" or "(not set)" is a bucket of its own, shown as
  "Other (value)". A facility with more than 1000 distinct values of a text property in one call fails the run and
  names the property: split by a property with fewer values, or give boundaries.
- A bucket has the same three counts as the link, over the same instances: those in the facilities, except the ones that
  exclusion rules remove. The buckets of a breakdown add up to the link's own count.
- A breakdown that does not fit fails the run before any instance is read, and the message names the property. The
  dashboard shows each breakdown under its metric, on the page of the view.
- A view's external id cannot be `TimeSeries`: the Data Modeling API reserves it, with `Float`, `Date` and a few other names.

Anything under the payload's `config` overrides `cq/config.py`'s `DEFAULT_CONFIG`. An override replaces the default it
names, whatever its type, and is never merged into it: `"tierByTypeCode": {}` clears the tier rules, and a mapping
that is not empty is the whole mapping. Keys the payload does not name keep their defaults. `exclusions` is a mapping
of four lists, so a supplied `exclusions` replaces all of them and any list it does not name is empty. The defaults
carry no project-specific rule: `tierByTypeCode`,
`defaultOwners`, `ownerPrefixRules`, `divisionTagPrefix`, `retiredTag` and `exclusions.decommissionedTags` are all
empty, and an empty rule is not applied (an empty required mapping makes the metrics that need it not applicable, with
a `mapping-empty` warning; with no `divisionTagPrefix` no asset gets a division, and rows carry none). The division
convention is the project's: set `divisionTagPrefix` to the prefix of the tags that name a division. `tierByTypeCode`
is validated when the config is built: every value must be the integer 1, 2 or 3 (a string, float, boolean, null or any
other number is a configuration error, raised before anything is read or written). No project's rules ship with
the function: a project supplies its own in the task's `config` (the workflow's `metrics*` variables).

**Resources have no defaults.** The deploying environment names what the function reads and writes, in the task's
`config` (a workflow passes the module's `metricsStreamExternalId`, `metricsSchemaSpace` and `metricsInstanceSpace`):

| Key | Needed by | Why |
|---|---|---|
| `schemaSpace` | every action | the space of the run-log containers; left out of facility discovery |
| `instanceSpace` | every action | the space the run rows are written to; left out of facility discovery |
| `stream` | a real `compute_metrics` run | the Records stream that is written. `validate` and `dry_run` never write it, so they do not need it |

A missing or blank one is a `ValueError` naming it, raised before the client is used, so nothing is read or written.
The container name (`relationshipContainer`) is part of the run log rather
than of an environment, so it keeps its default. The function reads no RAW table.

**What is deployed.** Toolkit zips the whole function folder, so the deployed package also contains the tests, their
fixtures (`parity_dataset.py`, `tiny_data.py`, `sample_rules.py`, all in the function's `tests/` folder, and `conftest.py`). This matches
the library's other functions, which keep `test_*.py` beside the handler (for example `cdf_entity_matching`), so the
packaging convention is unchanged. Nothing in `handler.py` or `cq/` imports any of those files (a test enforces it), so
production cannot pick up any rules without a task `config` that supplies them. `sample_rules.py` is a test fixture:
the rules and resource names that fit the sample dataset in `parity_dataset.py`. A possible packaging step is to move
the test files and fixtures out of the deployed function folder (for example by giving the function its own source
folder); that changes how the repository lays out functions, so it is deliberately not done here.

**Availability and warnings.** A metric that could not be measured for a reporting unit is written as a row with
`eligibleCount` 0 and `notApplicable` true, so it can be told apart from a measured zero (0 of N) and from "nothing was
looked at" (no row). Rows are registered per metric and unit only where the entities the metric is computed from
exist, and only when the unit has no row for that metric. The `complete` marker carries `warnings` (compact JSON, codes
and counts only) for empty required mappings, unmapped asset and equipment types, unavailable optional source views
(the `cdf_idm` maintenance views), populations with no entities, not-applicable metrics and truncated drill-downs. A run whose required source views cannot be read,
or that finds no facility space, writes nothing at all, so the previous run stays current.

**This is a port of the baseline implementation with three deliberate fixes.** It is typed and linted, and the
demo-only `seed_datapoints` and `seed_history` actions are not part of it. Its output was checked against the baseline
implementation's, row for row, except for the changes below, before that comparison was retired.

- **Tiers.** Tiering is off by default (`tieringEnabled`): no asset has a tier and the coverage metrics measure every
  asset. When it is on, an asset's tier comes only from its own type code in `tierByTypeCode`, which is empty by default. An entity
  that is not an asset inherits the tier of the asset it links to. Everything else has no tier; nothing is tier 3 unless
  a project maps a type to 3.
- **Roots.** A root is a parentless asset that has children; a standalone asset is an orphan; an asset whose parent was
  not loaded is a child. It no longer depends on how facilities are discovered.
- **Decommissioned equipment** is excluded by `exclusions.decommissionedTags` (a list, empty by default). The old scalar
  `decommissionedTag` is rejected, and `retiredTag` is empty by default.

Drilldown and classification records also get collision-safe external ids, and config mapping overrides replace instead
of merging.

Known limitation: the function reads only the facility spaces, so a parentless asset whose children all live elsewhere
looks standalone (an orphan, not a root).

Tests live beside the function and run with:

```bash
uv run pytest modules/dashboards/context_quality/functions/fn_context_quality_metrics/ --rootdir=. -q
```

They cover the discovery rules, the output against the baseline, the reader and the latest-datapoints lookup using
real Cognite SDK data classes, and the write order. `tests/test_context_quality_function_records.py` checks that
what the function writes fits the containers in this module.

### What the Time Series metrics mean

| Metric | What it measures | Property it reads |
|---|---|---|
| `tsToAssetRate` | The share of time series that are linked to an asset. Time series whose name starts with a configured `exclusions.syntheticTsPrefixes` prefix (none by default) are not counted. | `assets` on the time series (`CogniteTimeSeries.assets`): linked when the list is not empty |
| `freshness` | The share of time series that have a datapoint no older than `metricsFreshnessDays` (default 30) at the time of the run. A time series with no datapoints at all is stale. | the latest datapoint of each series, from the datapoints API (`retrieve_latest`); not a property of the node |
| `monitoringCoverage` | The share of **assets** that have at least one time series. It counts assets, so its total is the number of assets in scope, not the number of time series. | an asset is covered when some time series lists it in its `assets` |

An asset is **in scope** for `monitoringCoverage` unless it is a root asset, or tiering is on and it is not tier 1 or 2.
A time series left out by a synthetic prefix still covers its assets. The drill-down `tier1CoverageGaps` lists the assets without a time series (only tier 1 assets while
tiering is on), and `staleTimeSeries` lists each stale series as "no datapoints" or with the date of its last one.

### Compatibility

The container and view definitions are those of the first deployment of this backend, with its space, stream and view
version replaced by variables, so a deployment that already holds runs keeps reading them. Change them only
additively: a property that is deployed keeps its definition, and a new one is optional.

## Deployment

### Prerequisites

- A CDF project where the Records and Streams services are available: the deploy creates a stream and the function
  writes records to it. Cognite Functions and Data workflows must be available as well.
- Cognite Toolkit 0.8 or later. The module was built and checked with 0.8.191.
- The `record_views` alpha flag enabled in `cdf.toml`, because the containers are `usedFor: record` and the views
  are bound to a stream:

  ```toml
  [alpha_flags]
  record_views = true
  ```

- A deploying principal that may create spaces, containers and views (`dataModelsAcl`) and streams (`streamsAcl`).
  Writing and reading records is done by other identities and is not granted here.

### Data-modeling-only projects: name the function space

In a project that is set up as data-modeling-only (for example a location with `dataModelingType: DATA_MODELING_ONLY`),
the code of a Cognite Function is stored as a file in a data modeling space, not in the classic Files service, so the
function definition has to say which space holds it. The module leaves this out because most projects still use classic
Files, and a space name is specific to a project. In such a project, add one line to
`functions/context_quality.Function.yaml` after the module is added, naming a space that exists there and that the
deploying principal may write to (the project's other function modules show which one):

```yaml
- name: Context quality metrics
  externalId: "{{ metricsFunctionExternalId }}"
  space: <the project's function space>
```

Do this before `cdf deploy` and keep the line when the module is updated, because an update overwrites the file. If the
deploy of the function fails in a data-modeling-only project, this is the first thing to check. The module has no variable
for it: Toolkit has no conditional lines in its YAML, and it rejects an empty `space:`, so a variable that is empty by
default cannot be offered without making the line mandatory for every project.

### Adding the module to an existing Toolkit project

```bash
cdf modules add .
```

Select **Contextualization Quality Dashboard** > **Contextualization Quality Dashboard Backend**. Then:

```bash
cdf build
cdf deploy --dry-run
cdf deploy
```

### Deploying where the backend already exists

A stream's template cannot be changed after the stream is created, and existing records must stay readable. When
the project already has this backend, set the variables in `config.<env>.yaml` to the **existing** names and the
template the stream was created with, build, and read the dry run: the
containers, views and stream must show as unchanged. Do not delete or recreate the stream to obtain different names.

### The production workflow

`wf_context_quality_metrics` (version `v1`, one execution at a time) has three steps, all calling
`fn_context_quality_metrics`: `plan`, a dynamic task `shards`, and `finalize` (see "Running in parallel shards"). The
`plan` task's `config` carries the three resource names (`stream`, `schemaSpace`, `instanceSpace`, from the module
variables) and the project's rules (from the `metrics*` variables, empty by default), and hands them to every shard. It
is never given demo rules, and no seed or demo task is in it.

Execution path: the schedule trigger (or an operator) starts the workflow, which runs the function as the identity in
the trigger's `authentication`. The plan finds the facilities and appends the `started` marker, the shards append the
rows, and `finalize` appends the `complete` marker last. Any error fails its task (`onFailure: abortWorkflow`), which
fails the execution, so a failed computation is never recorded as a success; a run that fails before the end has no
`complete` marker and is never shown.

### Running in parallel shards

A project with millions of instances cannot be counted by one function call: it has ten minutes and limited memory. The
workflow therefore uses the *dynamic task* of Cognite Workflows, which runs tasks that a previous task returns, in
parallel:

1. **`plan`** (function action `plan`) counts the instances per space and kind with aggregate queries, so nothing is
   loaded, applies the same facility rule as a single call, decides what each call counts, writes `run:started`, and
   returns the run id and one task definition per call.
2. **`shards`** (dynamic task, `tasks: ${plan.output.response.tasks}`) runs those tasks, each a call of this function.
3. **`finalize`** (function action `finalize`) runs after every call has finished. It reads the `runPart` records
   (this is why the function group has `streamRecordsAcl` READ), checks that every call reported, and appends
   `run:complete` last with the summed row count and the calls' warnings merged. If one is missing it writes nothing,
   so the run is never shown.

**How the work is divided.** Each call counts one of two things:

- **Whole spaces** (`compute_shard`). A space with no more than `metricsShardTargetEntities` entities (default 100,000,
  configured views included) is counted whole, and small spaces share a call.
- **Part of a space** (`compute_batch`). A bigger space is split by kind (assets, equipment, time series, files, 3D
  objects, work orders, notifications, annotations, and each configured view). Kinds that are small enough share a
  batch. A kind that is still bigger than the target is cut into slices by the start of its instances' external ids:
  the plan counts how many instances start with each character, cuts further where a slice is still too big, and
  packs the slices into batches of about the target size. It only counts; it does not read the instances. A batch
  looks up what its entities link to outside it (the assets up a parent chain, whether a parentless asset has a child,
  whether an asset has a time series, and so on) with targeted queries, so a space's batches add up to the numbers of
  counting the space whole.

**Memory does not depend on how wide a configured view is.** A configured view is read a page of 500 instances at a
time, and each page is reduced to the instance's id, its link properties and its name before the next is asked for, so
a call holds a page of full instances plus what it keeps of the rest, however many properties the view has or how many
instances it holds. (An asset, equipment or other Core kind is read whole.)

**Time series are cut smaller.** Reading the latest datapoint of every time series costs far more per series than
reading an asset or a file, so a call gets at most `metricsShardTargetTimeSeries` of them (default 20,000), whatever
`metricsShardTargetEntities` is. A space that holds more time series than that is split even when it is under the general
target. Each task carries only the settings that differ from the function's defaults, which keeps the plan's output
(at most 180 KB of tasks) small enough for a run to have many tasks.

The number of calls follows the size of the project, at most `metricsMaxShards` (default 150). A workflow execution
may hold 200 tasks, generated ones included, and the plan, the dynamic task and `finalize` are three of them, so keep
it below 197; when the calls would be more, the target is made larger. At most 50 tasks run at the same time in a
project; the rest wait. The tasks carry the configuration, and a task's input and output may not exceed 0.2 MB, so the
plan also makes the target larger when a large config file would not fit, and rejects a configuration too large for
even one call.

**Running the calls one after the other.** `metricsMaxConcurrentShards` sets how many calls run at once: `2` (the
default) two at a time, `0` all at once, `1` one after the other, `N` in N lanes. The calls are listed heaviest first and a call waits for
the one N places before it (`dependsOn`), so with `1` a run is a chain; a call that fails stops the ones after it. Use
it to go easy on the project's data modeling and time series services, or to follow one run in order.

**Making the shards smaller for one run.** The workflow input takes an optional `planning` object that replaces
`shardTargetEntities`, `shardTargetTimeSeries`, `maxShards` and `maxConcurrentShards` for that run, without a deploy:

```json
{"extraLinks": [], "scope": "all", "planning": {"shardTargetEntities": 25000}}
```

Use it when a shard times out (a call may run for 10 minutes): halve `shardTargetEntities` and run again. Other
keys are rejected, and the usual limits apply (`maxShards` at most 190). To make it permanent, set the matching
`metrics...` variable and deploy. The schedule passes an empty `planning`, so scheduled runs use the deployed values.
If the calls would not fit a run, the plan makes the target larger until they do. Roughly, the entities of a project
divided by about 130 calls (what a run's output holds) is the lowest target a run can have; bigger calls take longer and
may time out, so for a very big project run fewer dimensions at a time (`scope`).

The plan's response lists `oversizedBatches` (a batch bigger than its target: a slice of ids the plan could not cut) and
`splitDeadlineReached` (the plan ran out of its time to cut). If the tasks would not fit the output limit, the plan
makes the target larger instead of failing, so check `oversizedBatches` when a run's batches are bigger than you set.
If a run is started without the `planning` key and the workflow service does not accept the missing reference, pass
`"planning": {}`.

**Reading a batch.** A batch reads its slices of external ids, and the chunks of ids when a slice has to be read by id,
on up to 4 threads. A call holds at most 4 instance reads at once (the project allows 8 in all, and two calls run at the
same time), so more threads do not earn 429s.

A slice that the service times out on is no longer read by id as one long run: it is cut finer (by the next characters of
the external ids, counted by the service) into slices of about 5,000 instances, and those are read together.

**A call that does not finish.** The platform stops a function call at ten minutes and a stopped call leaves no
output and no log. A shard or batch therefore gives up its counting 30 seconds before its 450-second budget ends (the platform's ten minutes include the start of the call) and
fails with an error that names the step it was in (reading entities, looking up what the batch links to, counting) and
what had slowed it (failed requests, fallbacks). Read it in the task's response, then make the shards smaller.

**What differs from one call (`compute_metrics`)**, because a call sees only part of the project:

- *Several spaces.* An entity that links to one in another space has no such entity loaded: its tier, division and
  discipline are unknown (whether the link is set is not affected), a parent in another space counts as not loaded
  (`parents-not-loaded`), and a work order is matched only with notifications of its own space. A facility is an
  instance space, so these are the exception; where they are common, call `compute_metrics`, which counts them exactly.
- *Batches.* A space may have several rows of one grain instead of one; the dashboard sums rows, so the totals are
  the same. The cap on a drill-down list is per space and kind, so the batches of a kind share it. A metric with
  nothing to measure in a batched kind is still shown as not applicable, but without the reason. The depth of an asset
  beyond `maxDepth` levels is a lower bound.
- *Retries.* A call reads and counts first and writes last. A read that still meets a busy project (408, 429, 5xx)
  after the retries of each query is started again from the beginning after 30 and then 60 seconds, while the first
  attempt leaves room for it in the call's ten minutes, and the task is retried once by the workflow (`retries: 1`).
  When even listing the ids of a slice times out, the ids are asked for in pages of 500, then 250, then 100 instead of
  the 1000 the SDK always asks for (`PAGE_SIZES`), each size starting the listing over. A call is stopped after ten
  minutes, so a read gives up after 450 seconds of the call (`CALL_BUDGET`): no retry pause that would not fit, and no
  smaller page without 60 seconds left, is started, and the error of the service is raised while it can still be said.
  Every `compute_batch` and `compute_shard` returns `timing` (a call that succeeds leaves no log): the `seconds` of
  each step (`count`, `write`, and the `total` since the call began) and, when something slowed it
  down, the `events` that did: failed requests by code (`http 408`), `read by id`, `ids in pages of 250`,
  `cut by first character`, `properties read in halves`, `lookup read in halves` and `restart after a pause`.
  A call that failed while writing may meet the immutable records it already wrote, and then fails the run as before;
  the run is started again.
- *Limits that remain.* Slices are cut by the start of the external ids: instances whose ids cannot be told apart by
  their first characters stay together in one slice, bigger than the target. A call has ten minutes, so a slice of
  millions of such instances can still be too much. Lookups for an asset batch ask about its ancestors level by level
  and about every asset, in chunks, so an asset batch is slower than a batch of another kind of the same size.

`compute_metrics` still exists for small projects, dry runs and comparison. `validate` is unchanged.

**Confirmed on a test deployment**: the dynamic task accepts the generated tasks and `${plan.output.response.…}`
resolves. **Still to confirm**: that `dependsOn` between the generated tasks makes them wait (start a run with
`metricsMaxConcurrentShards: 1` and read the tasks' start and end times).

### The Excel files of unlinked items

The drill-down lists in the stream are capped (200 rows per list, space and kind, which is what the dashboard lists of a metric), so the dashboard can show only a
preview. The full lists are **Excel files in Cognite Files**, so that the append-only stream does not grow with them
(records cannot be deleted; files can).

- While a run is counted, each piece of it (a shard or a batch) uploads its items as a small CSV part,
  `cq-unlinked-part-{runId}-{piece}.csv`, into the module's data set (`metricsDatasetExternalId`).
- After the run is complete, a fourth workflow task, `export`, reads the parts one at a time and writes the lists of
  each dimension into Excel workbooks: `cq-unlinked-{dimension}-{runId}-{number}.xlsx` (`configured` is the configured
  links). A sheet for every list that has items; a configured link has a sheet named `View.property`. The first file of
  a dimension starts with a `Summary` sheet, the numbers of the dimension's metric cards and how many rows each list has.
- **A file holds at most 500,000 rows** (`ROWS_PER_FILE` in `cq/export.py`), over all of its sheets, so a list of up to
  that many items is one sheet in one file, and a bigger one continues in the next file. The rows of a file wait on the
  disk compressed (about 20 bytes a row) and the file is written by `cq/xlsx_stream.py`, which streams each sheet's XML
  into the compressed `.xlsx` (about 50 bytes a row) instead of spooling it as plain text first (about 500 bytes a row, which is
  what ran the function out of disk). When a file is full it is uploaded and taken off the disk, and the next is started.
  What the export holds on disk is therefore about 35 MB for each dimension at most, **however many unlinked items there
  are**. (A single workbook for a run cannot be made that way: it would have to be whole on the disk before it is
  uploaded, and an Excel sheet cannot hold more than 1,048,575 rows.)
- The last file of a dimension has `last: true` in its metadata. A set without it was cut short by a failure, and a
  reader takes the newest run that has it (the dashboard does).
- The export then deletes the parts, the files of the same dimensions from earlier runs (only after all of the new files
  are uploaded, so a failed export leaves the earlier files), and every file older than `metricsExportRetentionDays`
  (30), which is also what removes the single workbooks and dimension files that earlier versions wrote.
- The task is separate from `finalize` and set to `skipTask` on failure, so a slow or failed export never keeps a run
  from completing. A part that cannot be uploaded adds an `export-failed` warning to the run.
- **In the dashboard**, "Download all unlinked (Excel)" opens a list of the files, a group for each dimension from the
  latest run that measured it, with a "Part n" button for each file when a dimension has several.
- **Access.** The function group has `filesAcl` READ and WRITE and `datasetsAcl` READ on the data set, and the dashboard
  users group `filesAcl` READ on it. Without them the export is skipped with the warning above.
- The workbooks are written by the function's own `cq/xlsx_stream.py`, which needs no package beyond the standard library.

### What a call used: memory and disk

A call that succeeds leaves no log, so what it used is in its **output** (in the workflow's run history, the output of the
task):

- every shard, batch and plan call has `timing.resources`: `peakMemoryMb`, the most memory the process has held since it
  started (a warm container runs calls in one process, so it can include a call before), and `memoryLimitMb`, what the
  container may use (null where the container does not say);
- the `export` call has `resources` with the same two, `disk` (`totalMb` of the disk the export writes to and
  `freeAtStartMb`), and `peakFolderBytes`, the most its folder held when it was looked at: while rows were spooled and
  while a workbook was on the disk beside the spools that were not yet used.

- the `export` call also has `seconds`, where its time went: `totals` (the first pass over the parts, for the numbers of the
  summary), `reading` (the second pass: fetching, parsing and spooling the rows), `building` and `uploading` (the workbooks),
  `tidying` (deleting the parts and the files that are replaced), `download` (the part of the first two spent fetching the
  parts) and `total`; and `uploadedBytes`. The call has about nine minutes (ten on some clouds): when `total` is near that,
  a run with more rows will not fit.

On a new project, compare `peakFolderBytes` with `freeAtStartMb` and `peakMemoryMb` with `memoryLimitMb` to see how much
room a run had. If it is close, lower `ROWS_PER_FILE` (`cq/export.py`) or `LINK_PAGE` (`cq/reader.py`).

### Trying the export again on a run

The export needs the run's parts, and removes them once it has written the files, so a run that was exported cannot be
exported again: called for such a run, the export writes nothing and says so (`exported: false`, with the reason), and
the files of the run are left as they are. To try the export more than once on the same run, call it with `keepParts: true`
and the parts stay. In Fusion, copy the **Input** of the run's `export` task and call the function with it (Functions →
`fn_context_quality_metrics` → Call function), with `"keepParts": true` added. The parts of a run whose export failed are
still there, so that run can be exported again with or without the option. An export of a run that has files from an
earlier export of it replaces them, so a smaller `ROWS_PER_FILE` leaves no file of the earlier one.

### Running with a config file

A person can start the workflow from the dashboard's **Run setup** dialog (opened by its run buttons) with an uploaded
config file (a list of `space:externalId:version` models, each with `View.property` links). The dashboard passes the
links as the execution input, `{"extraLinks": [...]}`, and the workflow hands them to the function (see "The metrics function"). The schedule
passes `{"extraLinks": []}`, so it never measures extra links. An `exclusionRules` section of the file is passed the same
way, as `exclusionRules` (see "Exclusion rules"); the schedule passes an empty list. A model's `breakdowns` travel with
its links (see "Breaking a link down").

The run executes as the person who started it (the dashboard opens a session from their own token), so that person
needs, in addition to the read-only dashboard group: `workflowOrchestrationAcl` WRITE, `sessionsAcl` CREATE, and what
the function group (`auth/context_quality_function`) holds, because the run does what that group does. This module does
not create such a group: grant the capabilities to the people who may run it.

A `${workflow.input.extraLinks}` reference in the function task's `data` resolves for a run started with an input
(confirmed on a test deployment). **Not yet verified:** that the scheduled trigger's `input` supplies it.

### Running some dimensions only

The dashboard's Run setup dialog builds this input from what the person chooses: all, some or none of the dimensions, and
all, some or none of the file's links. Every combination maps to the `extraLinks` and `scope` below, except choosing
nothing, which the dialog refuses. The file's rules the person left ticked go in `exclusionRules`, also for a run that
measures no configured links (see "Exclusion rules"). A run is never started without the dialog, except the first run of a
build that enables `VITE_CQ_AUTO_START_FIRST_RUN`.

A run measures **dimensions** (the cards of the dashboard: `asset-hierarchy`, `equipment-asset`, `time-series`,
`maintenance`, `files`, `model-3d`, `file-annotation`) and, when a config file was given, the **configured** links. The
workflow takes a `scope` in its input to say which of them a run is for:

| `scope` | The run measures |
|---|---|
| absent | every dimension, and the configured links when `extraLinks` is not empty (a run before scopes existed) |
| `"all"` | every dimension, no configured links (what the schedule runs) |
| `"configured"` | only the configured links (needs `extraLinks`) |
| `{"dimensions": ["files", ...] \| "all", "configured": true \| false}` | the named dimensions, and the configured links if asked |

A dimension is measured whole. The plan reads and counts only the kinds of data the chosen dimensions need
(`cq/scope.py`; time series and 3D model also read the assets, for their monitoring and asset coverage), and each piece
drops the rows of a dimension the scope leaves out, so what a scoped run writes for a dimension is what a full run writes
for it (a test checks that for every dimension). The facilities are still found from every kind. A scope that names an
unknown dimension, nothing at all, or the configured links without `extraLinks` fails the plan before anything is written.

**What a consumer sees.** The `complete` marker's `scope` property says which dimensions the run measured: `all`,
`all+configured`, `files,time-series`, `configured`, ... (a run without the property is `all`). "Current" for a
dimension is then the latest complete run whose scope covers it; the latest complete run is no longer enough, because
a run for one dimension holds only that dimension.

**The Excel files** of a scoped run are those of the dimensions it measured. They replace the files of the same
dimensions from earlier runs; the other dimensions keep the files of the run that last measured them (see "The Excel
files of unlinked items").

**One run at a time.** The workflow has `maxConcurrentExecutions: 1`. A consumer that starts runs should check for a run in
progress first and say so, instead of queueing a second one behind it.

### Exclusion rules

Exclusion rules take chosen entities out of the measurement, so that the denominator is what should be measured: test
assets, spare parts, anything a project does not want to count. An excluded entity is never dropped silently. It is
counted as excluded, under the name of the rule that took it, and the run records which rules it used.

**Where the rules come from.** Two places, added together (the deployment's first):

- the module variable `metricsExclusionRules`, which applies to **every** run, whoever starts it (the schedule, a run in
  Fusion, the dashboard);
- the `exclusionRules` section of a config file that a person runs with on the dashboard's Configuration page, for that
  run only.

A rule in the file never replaces one of the deployment's. A run started without a config file, or with one that has no
such section, applies the deployment's rules only, so the numbers do not depend on who started the run.

**The shape of a rule.** In a config file:

```yaml
exclusionRules:
  - label: Test assets          # a name, shown in the dashboard; each is used once
    appliesTo: assets           # the kind of entity, or a view of the file (below)
    field: externalId           # a property of that view, or externalId, space, createdTime, lastUpdatedTime
    operator: startsWith
    value: "TEST_"
```

In the variable, the same list is written as JSON text, like the module's other lists:
`metricsExclusionRules: '[{"label": "Test assets", "appliesTo": "assets", "field": "externalId", "operator": "startsWith", "value": "TEST_"}]'`.

`appliesTo` is one of `assets`, `equipment`, `timeSeries`, `files`, `objects3d`, `workOrders`, `notifications` or
`annotations`. It can also name a view of one of the models in the config file, as `View` or
`space:model:version/View`, but only when a link of the file names that view.

| Type of the field | Operators |
|---|---|
| Text | `equals`, `notEquals`, `startsWith`, `endsWith`, `contains`, `in` (a list of values) |
| List of text, such as `tags` | `includes` (one element equals the value), `in`, `isEmpty`, `isNotEmpty` |
| Number | `equals`, `notEquals`, `greaterThan`, `lessThan`, `in` |
| True or false | `equals` |
| Date or time | `before`, `after`: an ISO 8601 date or date-time. A date alone is the start of that day in UTC; no offset means UTC |
| Direct relation | `equals`, `in`, compared by the external id of its target. The target's space is ignored, so two targets with the same external id in different spaces both match |
| Any | `isEmpty`, `isNotEmpty` |

Text is compared **without case and without surrounding spaces**. A property that is missing or empty matches **only**
`isEmpty`: `source notEquals "PI"` does not exclude entities that have no source. To exclude everything that is not from
PI, including entities with no source, write two rules (with different labels), `isEmpty` and `notEquals "PI"`. Lists of numbers, lists of
relations, JSON and enumerations are not offered, because they have no operator.

**What an exclusion does.**

- The entity leaves the eligible count and the linked count of every metric of its kind, and the lists of gaps and the
  workbook. It is counted as excluded under `rule:<label>`. The built-in exclusions come first, and an entity that two
  rules match is counted once, under the first.
- It is left out **while counting**, after the lookups are built, so it stays in what other entities look at: an excluded
  asset is still the parent of its children, which do not become orphans, and a link to it is still a link.
- **An excluded time series still counts towards "asset has a time series".** Coverage is built from every time series,
  as it is for the built-in synthetic time series exclusion. Excluding a `TEST_` time series therefore does not make its
  asset look uncovered, and does not make it look covered by something real either: it only removes the series from the
  time series metrics.
- An asset is counted in three dimensions (`asset-hierarchy`, `time-series` through `monitoringCoverage`, and `model-3d`
  through `asset3dCoverage`) and leaves all of them (with tiering on, only the dimensions that would have counted it). The coverage metrics do not measure root assets, so an excluded root
  leaves only `asset-hierarchy`. The counts per type, class and category leave the excluded entities too.
- The number of entities a rule excluded is its count of exclusion rows in the dimension that counts its kind first
  (`asset-hierarchy` for assets, `equipment-asset`, `time-series`, `files`, `model-3d`, `maintenance`, `file-annotation`),
  not the sum over dimensions, which would count an asset three times.

**A rule that cannot be applied is skipped, and the run goes on.** The reasons: the field does not exist in the view,
the operator does not suit the type of the field, the value is missing or has the wrong shape, `appliesTo` names nothing,
a label is already used by an earlier rule that applies (the deployment's and the file's rules share one set of labels,
compared without case), or the rule is not an object, lacks a key, or has an unknown operator. Each skipped rule gives the run a warning,
`exclusion-rule-skipped`, with the rule's name and the reason (the available fields are listed), so a misspelled field is
easy to find. A rule that was applied and matched nothing is not a warning here: the dashboard shows it as matched
nothing.

**In the run log.** Each rule, applied or skipped, has one `exclusionRule` row (see "The run log"): the rule as it was
written, whether it was applied, and why not if it was skipped. A run therefore says which rules it used, and an older
run can be read after the rules have changed.

**Limits.** At most 900 rules in a run, and 100 kB of rules together; a run with more stops before it writes anything.
A rule can use the properties of the Core views and of the views of the config file's models, and the id, space and times
of an entity. A rule on a view that no link of the file names is skipped.

**A rule is about nodes, so it applies wherever they are counted.** A built-in kind is a name for its Core view:
`timeSeries` is `cdf_cdm:CogniteTimeSeries:v1`. So `appliesTo: timeSeries` and `appliesTo:
cdf_cdm:CogniteCore:v1/CogniteTimeSeries` are the same rule, and it removes the time series from the built-in Time Series
dimension **and** from a configured link on that view (such as `CogniteTimeSeries.unit`). The same holds for `assets`,
`equipment`, `files`, `objects3d`, `workOrders` and `notifications`. A view is the Core view by its identity, so a view of
the same name in another space is a different view and needs its own rule. The excluded count of such a rule is the one
of its kind.

**Runs in parallel shards.** The rules are not copied into the shard tasks, which would cost their size once per shard.
The plan writes them once, as the `exclusionRule` rows, before any shard starts. Each task carries only how many rules
apply and a short hash of them. Every shard rebuilds the rules from the stream and **does not count** unless it has
exactly the rules the plan decided; it waits up to 30 seconds for the stream, then fails, and the workflow runs a failed
task once more. `finalize` does not complete a run whose rule rows are missing. A run with no rules is exactly the run it
was: no rows, nothing read, the same tasks.

**`validate`** returns each rule with its status and the number of entities it excluded (`null` for a skipped rule and for a
rule only for views of the config file that are not Core views, which `validate` does not read), and writes nothing.

**A workflow input without the key.** A `${workflow.input.exclusionRules}` reference that was not filled in (a run started
by an older dashboard, or from Fusion without an `exclusionRules` input) is read as "no rules from a file", as it is for
`scope`. **Not yet verified on a deployed project:** that a missing key arrives as that text, as nothing, or as `null`;
all three are handled.

**Upgrading a deployed backend. This is a breaking change to `config.<env>.yaml`.** `metricsExclusionRules` is a new variable. Add `metricsExclusionRules: '[]'` to the
`variables.modules.dashboards.context_quality` block of every `config.<env>.yaml`, or `cdf build` stops with
`Unresolved variable 'metricsExclusionRules'`.

**Rolling back.** The change to the run log's container is additive (a nullable `ruleDefinition` text), and the data
modeling service refuses to remove a property from a container that holds records. To roll back, revert the function, the
workflow and the app, and keep the container as it is. Older readers ignore the `exclusionRule` rows and the `rule:`
categories.

### Location filters as a scope

The project's location filters (Locations in Fusion, `locations/*.LocationFilter.yaml` in Toolkit) can be used as a scope next
to facilities. The `plan` step (or the single-call run) reads them from the Locations API and writes one `location` row for
each one that lists instance spaces and is defined by nothing else: the row names the facilities those spaces are, so the
dashboard offers "Location" next to "Facility" and sums the rows of those facilities. Locations defined by a data set, an
asset sub-tree or an external id prefix, without instance spaces, or whose spaces are no facility of the run cannot be told
from rows that are counted per space; they are left out and a `location-unsupported` warning counts them by reason.
Locations never fail a run: if they cannot be read, none are offered and `locations-unavailable` is warned. The function's
group needs `locationFiltersAcl` read. A run started from the dashboard executes with the signed-in person's access, so
whoever starts runs needs `locationFiltersAcl` read too (the dashboard users group has it); without it that run offers no
locations and warns `locations-unavailable`.

### Access

| Group | Capabilities | Why |
|---|---|---|
| `producer_context_quality_function_dev` (the identity the workflow runs as) | `projectsAcl` read and list, `groupsAcl` list, `sessionsAcl` create, `functionsAcl` read and write (library convention for a workflow identity); `dataModelsAcl` read on `cdf_cdm`, `cdf_idm` and the schema space; `dataModelInstancesAcl` **read** on `metricsSourceSpaces`; `timeSeriesAcl` read; `locationFiltersAcl` read; `streamRecordsAcl` **write** on the instance space | read the entities, datapoints and location filters, append records |
| `consumer_context_quality_dashboard_dev` | `projectsAcl` read and list, `groupsAcl` list, `streamRecordsAcl` **read** on the instance space, `dataModelsAcl` read on the schema space, `streamsAcl` read, `locationFiltersAcl` read, `appHostingAcl` read and run on the `context-quality-dashboard` app | read the run log, open the dashboard app, and let the runs they start read the location filters; the stream settings read is optional (the dashboard works without it) |

Neither group can write instances or deploy anything, and the dashboard group cannot write at all. The scopes come from
the module variables, never from `all` except where the capability has no narrower scope (`timeSeriesAcl`, `streamsAcl`).
Not validated against a deployment: that `timeSeriesAcl` read with `all` scope is the narrowest that serves the latest-datapoint
lookup for data-model time series, and that `functionsAcl` write is needed to call a function from a workflow. Both
follow the library's other workflow groups; tighten them after the first dry run if the project allows it.

### Deployment inputs

The scheduled trigger and the groups need values this repository cannot hold. Set them in `.env` (the names are the
defaults of the variables above) before `cdf build` and `cdf deploy`:

| Environment variable | What |
|---|---|
| `CQ_FUNCTION_GROUP_SOURCE_ID` | The identity provider's id of the group whose members get the function group's capabilities |
| `CQ_DASHBOARD_GROUP_SOURCE_ID` | The same, for the people who use the dashboard |
| `CQ_FUNCTION_CLIENT_ID`, `CQ_FUNCTION_CLIENT_SECRET` | The client credentials the schedule runs as. The client must be a member of the function group |

Without them `cdf build` leaves the placeholders in the output and `cdf deploy` cannot create the trigger or the groups.
`cdf build` without CDF credentials also reports `UNVERIFIED-REFERENCE` for `cdf_cdm` and `cdf_idm`, the system spaces
the groups name; the library's `cdf_ingestion` module reports the same, and it clears when the build can reach CDF.

### What this module does not deploy

The dashboard app (see `modules/tools/apps/context_quality_dashboard`). Check your project's stream quota before adding a stream.

### Open decisions

- **Version on the run marker.** The `run` marker may declare a `contractVersion`, and the dashboard reads it when
  present. The deployed `ContextQualityRelationship` container has no such property.
  Adding an optional property is additive, but whether Toolkit may add a property to a record container that
  already holds data has to be confirmed with `cdf deploy --dry-run` against a deployment that holds data before
  the property is added.
- **Default stream template.** The default is `BasicArchive`. Confirm that it is the right production default and
  size it for the run frequency (the retention and the filter window both come from the template).

### Function dependencies

Do not rely on a function's `requirements.txt` alone. In this repository the deployed dependencies come from
`deploy_dependencies` in `PACKAGE_SPECS` in [`scripts/generate_uv_member_projects.py`](../../../scripts/generate_uv_member_projects.py);
`scripts/export_deploy_requirements.py` writes each function's `requirements.txt` from it, the function folder gets a
generated `pyproject.toml`, and the path is registered under `[tool.uv.workspace] members` in the root
`pyproject.toml` and locked in `uv.lock`. This function's entry is `cognite-sdk>=7.89.0,<8` (the floor the existing
`dashboards/context_quality` function uses) with Python `>=3.11,<3.14`, and its tests have been run against SDK 7.94
(locked) and 7.89.0 on Python 3.12 and 3.13. CDF Functions install the listed packages on top of the Functions
runtime. See [`scripts/README.md`](../../../scripts/README.md).

## Module Structure

```
context_quality/
├── data_sets/
│   └── context_quality.DataSet.yaml
├── functions/
│   ├── context_quality.Function.yaml
│   └── fn_context_quality_metrics/   # handler.py, cq/, tests, pyproject.toml, requirements.txt
├── workflows/
│   ├── context_quality.Workflow.yaml
│   ├── context_quality.WorkflowVersion.yaml
│   └── context_quality.WorkflowTrigger.yaml
├── auth/
│   ├── context_quality_function.Group.yaml
│   └── context_quality_dashboard_users.Group.yaml
├── data_modeling/
│   ├── context_quality_metrics.Space.yaml
│   ├── context_quality_instances.Space.yaml
│   ├── containers/
│   │   └── ContextQualityRelationship.Container.yaml
│   └── views/
│       └── ContextQualityRelationship.View.yaml
├── streams/
│   └── context_quality_metrics.Streams.yaml
├── default.config.yaml
├── module.toml              # id: dp:context_quality:backend
└── README.md, REFERENCE.md
```

Tests: `tests/test_context_quality_module.py` for the containers, views, stream and variables,
`tests/test_context_quality_deployment.py` for the workflow, trigger, groups and variables, and
`tests/test_context_quality_function_records.py` for what the function writes.

## Support

- Change the containers and views only additively, and run `uv run pytest tests/test_context_quality_module.py`.
- For troubleshooting Toolkit deployment, see [docs.cognite.com](https://docs.cognite.com) or
  `#topic-deployment-packs` on Slack.
