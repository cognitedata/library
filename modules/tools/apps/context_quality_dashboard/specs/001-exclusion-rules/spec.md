# Spec 001: Exclusion rules

Ticket: AT-187 (Contextualisation Quality Dashboard v2).
Status: draft 2, revised after a review against the backend and app code. Nothing here is built yet.

## 1. Summary

Let a user remove chosen entities from the quality measurement, so that the denominator reflects what should be
measured. An excluded entity leaves the eligible count, the linked count and the gap lists, and is reported as
excluded, so the change to the denominator is visible.

**What exists today.** The function already has built-in exclusions: synthetic time series prefixes, location-centric
file categories, excluded file extensions and decommissioned equipment tags. They are set per deployment in the module
variable `metricsExclusions` (a JSON object with those four lists), passed to every run as `config.exclusions`. They
are fixed in kind: a user cannot exclude by an arbitrary field.

**What this adds.** User-defined **exclusion rules** on any field of the entities being measured. A rule has a field,
an operator and a value. They are a separate mechanism from the four built-in lists, with their own names
(`exclusionRules`, `metricsExclusionRules`, category `rule:`), so nothing existing changes meaning.

The ticket asks for "one or two standard exclusions: name, externalId". Those are the first two fields a rule can use;
the design allows every field of every view the function reads.

## 2. Scope

In scope:

- **Where rules come from.** Two places, which are added together (section 7):
  - the deployment: the module variable `metricsExclusionRules`, applied to every run whoever starts it;
  - the config file a person uploads in the dashboard, for the run started with it: an `exclusionRules` section.
- Rules on any property of a view the function reads: the Core and maintenance views, and the views of the models
  named in the config file's `models` section.
- Rules on the system fields `externalId`, `space`, `createdTime`, `lastUpdatedTime`.
- A lenient run: a rule that cannot be applied is skipped with a warning, and the run goes on.
- Excluded counts in the run log and in the app, and the rules each run used.

Out of scope (see section 12):

- Exceptions: entities that count and have a gap that someone accepted. This feature removes entities from the
  denominator only.
- Storing rules in CDF and editing them in the app.
- A preview of a rule's impact before a run.
- Regular expressions.
- Views that no config-file link names.
- Propagating an exclusion to linked entities (excluding an asset does not exclude its equipment).

## 3. User stories and acceptance scenarios

**US1: exclude by external ID or name.** As a data steward, I list rules on `externalId` and `name`, and the
dimension's denominator no longer includes the matching entities.

- Given a rule `externalId startsWith "TEST_"` on assets, when the run completes, then no asset whose external ID
  starts with `TEST_` is in the eligible count, the linked count or the gap list of any asset metric.
- Given the same run, the excluded count appears under the rule's label.

**US2: exclude by any other field.** I exclude equipment whose `description` contains "spare", or time series whose
`source` (a direct relation to a source system) equals `sap_test`, or files not updated since a date.

**US3: exclude custom-view entities.** My config file names a custom model with a link on `Pump`. I add a rule on
`Pump.facilityCode`, and pumps with that code are excluded from the extra-link counts.

**US4: a mistake does not break the run.** I misspell a field name in one rule. The run completes, that rule is
skipped, the other rules apply, and the run notes tell me which rule was skipped and why.

**US5: I can tell what a run used.** For the dimension I am looking at, I can see which rules were applied, how many
entities each excluded, and which rules were skipped. A rule that excluded nothing is shown as such.

**US6: the number does not depend on who started the run.** The scheduled run, a run started from Fusion, and a run
started from the dashboard with a file that has no `exclusionRules` section all apply the deployment's rules.

## 4. Rule format

```yaml
exclusionRules:
  - label: Test assets            # required; unique across all rules of the run; shown in the app
    appliesTo: assets             # required
    field: externalId             # required
    operator: startsWith          # required
    value: "TEST_"                # required, except isEmpty / isNotEmpty; a list for `in`
```

In the module variable `metricsExclusionRules` the same list is written as JSON text, as the module does for its other
lists (for example `metricsOwnerPrefixRules: '[]'`): `'[{"label": "Test assets", "appliesTo": "assets", ...}]'`.

| Key | Required | Meaning |
|---|---|---|
| `label` | yes | Name of the rule. Unique across the deployment's rules and the file's. Shown in the app |
| `appliesTo` | yes | The kind of entity or the view the rule is for (below) |
| `field` | yes | A property of the view, or `externalId`, `space`, `createdTime`, `lastUpdatedTime` |
| `operator` | yes | One of the operators below |
| `value` | yes* | The value to compare with. *Not for `isEmpty` / `isNotEmpty` |

### Where a rule applies (`appliesTo`)

`appliesTo` is required, so that a rule never lands on an entity kind by accident (`name contains "SPARE"` would
otherwise also match files), and so that "the field exists in no view the rule applies to" is decidable.

- A built-in kind: `assets`, `equipment`, `timeSeries`, `files`, `annotations`, `objects3d`, `workOrders`,
  `notifications` (the exact names are taken from the function's own entity kinds when this is implemented).
- A custom view: `View` or `space:model:version/View`. The longer form is for two models that hold views with the
  same name.

### Operators

| Field type | Operators |
|---|---|
| Text | `equals`, `notEquals`, `startsWith`, `endsWith`, `contains` (substring), `in` |
| List of text (for example `tags`) | `includes` (one element equals the value), `in`, `isEmpty`, `isNotEmpty` |
| Number | `equals`, `notEquals`, `greaterThan`, `lessThan`, `in` |
| Boolean | `equals` |
| Timestamp / date | `before`, `after` |
| Direct relation | `equals`, `in` (both compare the target's external ID), `isEmpty`, `isNotEmpty` |
| Any | `isEmpty`, `isNotEmpty` |

- **Text comparison is case-insensitive.** The rule's value and the field's value are both case-folded and trimmed
  before they are compared, for every text operator and every text field, `externalId` included. External IDs are
  case-sensitive in CDF, so a rule can match IDs that differ only by case. That is accepted: names that differ only by
  case are not expected in practice. A consequence is that a rule can never be turned into a server-side filter,
  because Data Modeling filters are case-sensitive: every rule is evaluated by the function, on the entities it reads.
- **Missing values.** A missing or empty value matches **only** `isEmpty`. Every other operator, `notEquals`
  included, needs a value to compare. So `source notEquals "x"` does not exclude entities that have no source. This
  keeps a negative rule from removing every entity that lacks the field. Because text is trimmed, a text that is
  empty after trimming (whitespace only) counts as empty. To exclude everything that is not from PI, **including**
  entities with no source, write two rules: one with `isEmpty` and one with `notEquals "PI"`.
- **Timestamps.** `before` and `after` take an ISO 8601 date (`2024-01-01`) or date-time. A date alone means the start
  of that day in UTC. A date-time without an offset is read as UTC; one with an offset is honoured.

## 5. Behaviour

### 5.1 Matching and effect

- A rule matches an entity when the entity is of a kind the rule applies to and the field's value satisfies the
  operator.
- **Exclusion is applied at count time, as the built-in exclusions are:** in `metrics.compute`, after the lookups are
  built, where the code counts the entity and `continue`s. It is **not** applied when entities are loaded. So an
  excluded entity stays in the lookups that other entities use: an excluded asset is still a parent, so its children do
  not become orphans and depth checks are unchanged; the tier, division and discipline context of linked equipment and
  time series is unchanged; and it can still be the target of a link. This is what "an exclusion applies to the entity
  itself and propagates nothing" means.
- An excluded entity leaves every metric counted from its kind, in every dimension that counts it, and its row in the
  gap lists and the workbook of unlinked items. One exclusion row is written per dimension the entity leaves, and only
  for the entities that dimension would have counted: the coverage metrics (`monitoringCoverage`, `asset3dCoverage`) do
  not measure root assets, so an excluded root leaves only `asset-hierarchy`:

  | Kind | Dimensions it leaves |
  |---|---|
  | Asset | `asset-hierarchy`, `time-series` (the `monitoringCoverage` metric counts assets) and `model-3d` (the `asset3dCoverage` metric counts them too) |
  | Equipment | `equipment-asset` |
  | Time series | `time-series` |
  | Work order, notification | `maintenance` |
  | File | `files` |
  | 3D object | `model-3d` |
  | Annotation | `file-annotation` |

- The classification rows (`cls:`, the counts per type, class or category) leave the excluded entities too, as they
  do for the built-in exclusions. Otherwise they would count entities that the metrics no longer count.
- Removing the entity from the numerator and the denominator together is required: a linked entity left in the
  numerator would let a score pass 100%.
- **Coverage.** Excluding a time series does not change which assets have one: `monitoringCoverage` is built from all
  time series, as it is today for the synthetic-time-series exclusion, and in sharded runs from the cross-shard lookups
  (`cross.ts_assets`). So no rule has to reach the cross-shard lookups. This will surprise people: a `TEST_` time
  series that is excluded still gives its asset coverage. So it is said where users will look: in `REFERENCE.md`
  (section "Exclusion rules"), and as a short hint next to rules for time series in the app (section 8).
- **Views of the config file.** A rule on a view of one of the file's models (`appliesTo` is `View` or
  `space:model:version/View`) works the same way, with these details. A view can be named only when a link of the file
  names it. The nodes the rule excludes leave the view's link counts (`extraLink` rows) and its gap lists, and are
  counted as `exclusion` rows whose dimension is `model/View`, **once per node**, however many links the view has.
  Facility discovery for the file's models still counts the excluded nodes, as it does for the Core entities, and a
  view whose nodes are all excluded is not treated as empty: a facility that holds such nodes still gets a count of zero
  (found when testing on a project: without a row the dashboard showed an older run's figure for the link). `validate` does not read the file's links, so it gives
  no excluded count for such a rule (`null`).
- **One view, one rule.** An exclusion is about **nodes**, so it applies wherever those nodes are counted. A built-in
  kind is a name for its Core view (`timeSeries` is `cdf_cdm:CogniteTimeSeries:v1`), so a rule for the kind and a rule
  for that view among the file's links (`cdf_cdm:CogniteCore:v1/CogniteTimeSeries`, or `CogniteTimeSeries`) are the
  **same rule**: it removes the nodes from the built-in dimension and from the link counts and gap lists. The kinds
  that are nodes have Core views (`assets`, `equipment`, `timeSeries`, `files`, `objects3d`, `workOrders`,
  `notifications`); annotations are edges, which links do not count. A view is the Core view only by its identity
  (space, external id and version), so a view of the same name in another space is another view and needs its own
  rule. A rule for a Core view is counted for its kind as for any rule (the home dimension), and the `exclusionRule`
  row records the kind the function resolved the rule to (`kind`). The file's models are read for this whenever a rule
  is for a Core kind and the run has links, so that the link counts and the built-in counts never disagree about a
  node; a rule for a kind in a run without links, or with links that are not well formed (`validate`), reads nothing of
  the file.
- **Built-in exclusions come first.** An entity that a built-in exclusion removes is not tested against the rules and
  not counted under a rule. Existing categories and counts, and the parity test, are unchanged.
- An entity that matches several rules is counted once, under the **first** matching rule in order: the deployment's
  rules, then the file's, each in the order written.
- A rule applies wherever its dimension is measured, whichever `scope` the run has. A rule for a dimension that the
  run does not measure is not evaluated. That is not an error and gives no warning.
- With no rules, the run's output is identical to today's (section 9).

### 5.2 Rules that cannot be applied are skipped

A rule is **skipped**, and the run goes on with the others, when:

1. the field exists in none of the views the rule applies to;
2. the operator does not suit the field's type (for example `before` on text, or `notEquals` on a direct relation);
3. the value is missing or has the wrong shape (a list for `in`, a date for `before`);
4. the rule is malformed (a missing key, an unknown operator or kind, a repeated label).

A rule whose field exists in some of the views it applies to (a custom `appliesTo` that names a view; a kind with
more than one view) is applied to those and not to the others. That is not an error.

Each skipped rule produces a warning on the run, with a stable code, the rule's label and the reason. Example:

> `exclusion-rule-skipped`: "Spare parts": field "descripton" not found in CogniteEquipment. Fields: description, name, ...

The available fields are known because the view definitions are read (the Core views, and the config file's models
through `validate_extra_links`). The list of fields in a warning is capped (at most 10 names, 300 characters in all),
because the `complete` marker holds at most 4000 characters of warnings for the whole run.

A rule that matches nothing is **not** a backend warning. In a sharded run a rule that matches nothing in one shard is
normal, and only `finalize` could add up the shards. The app shows it instead: it counts the run's exclusion rows per
rule, and a rule that was applied with a count of 0 is shown as "matched nothing" (section 8).

**The count of a rule** is the number of its exclusion rows in the dimension that counts its kind first: `asset-hierarchy`
for assets, `equipment-asset`, `time-series`, `files`, `model-3d`, `maintenance` and `file-annotation` for the others. It
is not the sum over all dimensions, because an asset is counted in three of them, and a sum would count each excluded
asset three times. `validate` and the app use the same definition.

This differs on purpose from the config file's `models` and `links`, where a wrong name fails the run before anything
is written. Models and links keep that behaviour. Exclusion rules are validated separately.

### 5.3 Planning, shards and where the rules live

The rules cannot be copied into each shard. `plan` puts one shared block (`runId`, `extraLinks`, `config`, `scope`)
into every shard task, and all the tasks together must fit in 180 KB (`MAX_TASKS_BYTES`), because what `plan` returns
is a task's output, which a workflow limits to 0.2 MB. Rules in that block would be paid for once per shard: with 150
shards, 1 KB of rules costs 150 KB, and the check (`tasks_fit`) would quietly reduce parallelism or fail the plan.

So the rules are stored **once** per run:

1. `plan` decides the **effective rules** (the deployment's and the file's, without the skipped ones, with the reason
   for each skipped one) and writes them as `exclusionRule` rows (section 6.2) **before** any shard starts.
2. Every shard, and `finalize`, reads the rules of the run by `runId`. A shard never decides for itself, so shards
   cannot disagree. This is the way `finalize` already reads the `runPart` rows of a run.
3. The shard tasks carry no rules, so the task budget is unchanged. This includes the deployment's rules: they reach
   `plan` in its `config`, and `plan` hands its config on to every shard (`common["config"]`), keeping only the values
   that differ from the function's defaults (`_non_default`). Any real rules differ from the default, so they would
   be copied into every shard. So `plan` removes `exclusionRules` from the config it passes on. A test checks that
   the shard tasks carry no rules when the deployment has some.
4. **A shard must not count with fewer rules than the plan decided.** A stream that has not caught up would let a
   shard read zero or only some of the rows, and it would then count without those rules, with no error, and the
   shards would disagree. So the shared block carries the **number of effective rules and a short hash of them**
   (a few bytes per task). A shard checks what it read against both, and **fails** if they differ. A shard task is
   retried once (`retries: 1`), so a lag becomes a retry, and a longer one a failed run, which is never shown (the
   previous run stays current), rather than a wrong denominator. The shard may re-read a few times, briefly, before
   it fails. `finalize` makes the same check.
5. **How the pieces and `finalize` know what to expect.** The check is `{count, digest}`, where the count is the number
   of rules that apply and the digest hashes their definitions in order. It goes in every task (a few bytes). The plan
   also keeps `{count, digest, rows}`, where `rows` is every rule's row, in its own part record (`cellsJson`), which
   `finalize` already reads. So `finalize` needs no new input from the workflow: it checks that all `rows` rule rows
   are in the stream before it completes the run, and does not complete it otherwise.
   - A piece rebuilds the rules from the **applied** rows, in the order of their positions. It checks the catalog
     again, so a piece and the plan agree as long as the views did not change during the run; if they did, the hash
     differs and the piece fails.
   - The plan decides the rules with **the links the pieces will have**: the file's links only when the run's scope
     includes them. A rule for a view of the file in a run that is not for the links is skipped, as unknown, by the
     plan and by every piece alike.
   - A piece waits for the stream up to 30 seconds, reading again every 2 seconds, and then fails.
6. **With no rules that apply, nothing changes in the tasks.** The tasks carry no check and the pieces read nothing, so
   a deployment without rules does no extra stream read per shard, takes none of the lag risk, and its shard tasks
   are byte-identical to today's, as "no rules, no change" (section 9) requires. With no rules at all, the plan writes
   no `exclusionRule` rows either. If rules were given and every one was skipped, it writes their rows, so that the run
   says why, and the tasks are still identical to today's. A test compares the tasks.

**Risk to test in part 2:** a shard must be able to read what `plan` wrote. The Records stream may not make a new row
readable at once. The check in point 4 turns that into a retry or a failed run. If a dev project shows that retries
often do not help, the fallback is to put the effective rules into the shard tasks only when they fit (`tasks_fit`
per copy) and otherwise to fail the plan with a message that says the rules are too large, never to reduce
parallelism silently.

### 5.4 The single-call path

`handler.py` still has `compute_metrics`, which computes the whole run in one call with no `plan` and no shards (for
small projects and for comparison), and `validate`, which computes without writing. Both **apply the rules directly**,
from the deployment's `config` and the payload, with the same parsing, skip logic and warnings as `plan`. There is
nothing to read back from the stream and no count or hash to check, because one process holds all the data.
`compute_metrics` writes the same `exclusionRule` rows and `rule:` exclusion rows as a sharded run, so the app reads
both alike. `validate` writes nothing: it returns each rule's status (applied, or skipped with the reason) and its
excluded count in its response, next to the totals and warnings it returns today. A run with no rules is unchanged.
A test checks that a single-call run and a sharded run of the same data give the same counts under the same rules.

## 6. Data and run log

### 6.1 CDF data read

No new views, containers or spaces, and no new capability.

- Views already read: the Core views (assets, equipment, time series, files, 3D objects, diagram annotations) and the
  maintenance views of `cdf_idm`.
- Views read through the config file: the views of the models in its `models` section, which are already read in full,
  properties included (`load_extra_links`).
- The loader turns each entity into a small typed row that keeps only the fields the metrics use today (for assets:
  `space, id, name, tags, parent, type, ...`), so a rule on another field (for example an asset's `description`)
  cannot be tested unless it is carried through. Decision: `plan` knows the effective rules, so it also tells the
  loader which extra fields to keep. Each row gets a small dictionary holding only those fields. With no rules nothing
  extra is kept, so memory use does not change. This covers diagram annotations too.
- `createdTime` and `lastUpdatedTime` are dropped when the Core rows and the custom-view nodes are loaded, so rules on
  those two fields need them carried through. `externalId` and `space` are already available.

### 6.2 Run log

Rows are raw counts and new properties may only be optional, so older runs stay readable.

- **Excluded counts** reuse the existing `exclusion` row kind. The category is `rule:<label>`, **not** `user:<label>`:
  the backend already writes `user:decommissioned` and `user:file-extension`, and the app has its own names for
  `user:` categories, so a rule labelled "decommissioned" would merge into a built-in bucket. The `exclusionCategory`
  column is plain nullable text, so any label fits and no schema change is needed for this. Each exclusion row also
  carries the dimension, as today.
- **The rules of a run** are written as a new row kind, `exclusionRule`, **one row per rule**, by `plan`, before the
  shards. A row carries the category (`rule:<label>`) and one new optional text property, `ruleDefinition`: the rule
  as written, with its status (`applied`, or `skipped` and the reason) and its `source` (`deployment` for a rule of
  `metricsExclusionRules`, `file` for one of the config file), so that the two can be told apart afterwards. It carries **no count**: counts come from the
  exclusion rows, which the app sums by category. The new property is optional and is added to the container and to
  the view, so older runs stay readable and an older deployment only gains a column.

## 7. Workflow and deployment

The workflow already passes the deployment's `exclusions` to the function task's `config`
(`exclusions: {{ metricsExclusions }}`), and that applies to every run, whoever starts it. The rules of record go the
same way:

- New module variable `metricsExclusionRules`, JSON text, default `'[]'`, documented in `default.config.yaml` next to
  the others. It is passed to the function task in `config` as `exclusionRules`.
- The config file's `exclusionRules` section is passed as the workflow input `exclusionRules`, to the same task.
- **How they combine:** the file's rules are **added** to the deployment's (the deployment's first). They do not
  replace them, so a person cannot silently drop the standard exclusions. A label used in both is a malformed rule
  (skip reason 4).
- The scheduled trigger's input passes `exclusionRules: []`. A run started from Fusion with the README input
  (`{"extraLinks": [], "scope": "all", "planning": {}}`) and a dashboard run with a file that has no `exclusionRules`
  section both apply the deployment's rules only, as the schedule does (US6).
- A run with a file that adds rules is different from the schedule, and that is by design. The app shows the rules
  each dimension's current run used (section 8), so the difference is visible.

## 8. App

- `runConfigFile.ts`: parse the `exclusionRules` section and check its **shape** (keys, operator names, value types,
  repeated labels). The file is either the bare list of models it always was, or a mapping with a `models` section and an
  `exclusionRules` section (a file may carry only the rules); any other section name is an error. The app refuses a file
  with a malformed rule, where the function would skip it, so that a typo is seen before a run is started. Field names are checked by the function, which has the view definitions.
- `runRequest.ts`: add the rules to the run input.
- **Rules shown.** The Configuration page and the run notes show the rules the run used, from the run's `exclusionRule`
  rows: each rule with its status, its excluded count (its rows in the home dimension of its kind, section 5.2), and "matched
  nothing" when an applied rule has a count of 0. Skipped rules show their reason.
- **Buckets.** `buildExclusionBuckets` drops any category not in its fixed table, so `rule:` rows would be invisible.
  It is extended: a category starting with `rule:` becomes a user bucket whose label is read from the matching
  `exclusionRule` row, not made from the category text (`titleCase` would reshape it).
- **Per dimension.** The current run is chosen per dimension (the latest complete run that covers it), and a scoped
  run's workbook takes the other dimensions from older runs. So "the rules the run used" is per dimension. The app
  reads the rules from the run that is current for the dimension on screen. Rule sets are compared **by content**, not
  by run: as a sorted set of the rule definitions (label, `appliesTo`, field, operator, value), skipped rules left out.
  Otherwise the note would appear after every scoped run even when the rules did not change. Where the dimensions'
  current runs used different rule sets, Overview says so in one line, with the dimensions it concerns, and the
  workbook sheet of each dimension states the rules of its own run.
- **Coverage hint.** Next to rules for time series (and in the rule list), a short hint says that an excluded time
  series still counts towards "asset has a time series".
- **Cleanup.** The existing mock "Exclusion rules" types, mock data and i18n strings (rule kinds `file-extension`,
  `tag-pattern`, `lifecycle-status`, `id-prefix`) are not rendered by any component. They are removed, not replaced.
- All new text in `en.json` and `ja.json`.

There is **no preview** in this feature. The function's `validate` action runs the whole project in one call (the path
the shards exist to avoid), reads `extraLinks` only to know the fields of the views, and never loads their nodes (so it could not preview rules on custom views), and the app
cannot call a function (dashboard users have no `functionsAcl`; runs go through the workflow with a session). A preview
needs a dry-run mode of the workflow itself and is a follow-up (section 12). Until then, a run reports the effect of
each rule after the fact, as above.

## 9. Compatibility and risk

- **No rules, no change.** A run with no rules produces the same rows as today. This is checked against the existing
  parity dataset.
- **Older runs** have no `exclusionRule` rows. The app treats that as "no rules were used".
- **Input size.** Measured on a dev project, on an AWS cluster:
  - **Function call data:** a call with 1,000 kB of data was accepted, and one with 1,500 kB was rejected with
    `413 The size of the data field is too large`. The documentation lists 240 kB for AWS, which this cluster does
    not enforce, so the documented figure is not a reliable guide.
  - **Workflow task input and output:** the documentation gives 0.2 MB per task. This is **not measured**, and
    neither is the limit on the workflow **execution input**, where the app puts the file's rules. Testing them needs
    a workflow run. They matter once per run (the rules are stored once, section 5.3), not once per shard.
  - **A cap on the number of rules.** At most 900 rules are allowed in a run, the deployment's and the file's together,
    applied or skipped. Each is a row in the stream, and one read of a run's rows returns at most 1000, so more could
    not be read back by a piece. `plan` refuses more, before it writes anything.
  - **A cap on the rules.** The total size of the rules in a run (the deployment's plus the file's) is capped at
    100 kB, provisionally, with a message that suggests `startsWith` or `contains` rules in place of long `in` lists.
    The cap is enforced in two places, because no one place sees both sets. **The app** checks the file's rules and
    refuses an oversized file before the run starts. **`plan`** checks the total (the deployment's plus the file's) and
    fails the run with the same message; it does so before it writes anything, so nothing is shown and the previous
    run stays current. A typical rule is about 110 bytes, so hundreds fit.
    The cap is revisited when the workflow limits are measured.
- **Typos.** Skipping a rule is lenient on purpose, so a typo can quietly give a different denominator. The skip
  warnings and the "matched nothing" display in the app are what catch it, so they are part of the feature.
- **Fields outside the read views.** A custom property of a view that the config file does not name cannot be used. A
  rule on it is skipped with a warning.
- **Excluding too much.** A rule such as `space equals "x"` could remove most of a dimension. The excluded count per
  rule is always shown. A warning when a rule excludes more than a set share of a dimension is a follow-up.
- **Reading rules in shards.** See the risk in 5.3.

## 10. Testing

Test first, per the repo rules.

Function (`fn_context_quality_metrics`):

- Rule parsing: valid rules, every skip case in 5.2, a repeated label, a label repeated between the deployment and the
  file, a missing `appliesTo`.
- Each operator on each field type, including a missing value (only `isEmpty` matches) and timestamp formats.
- A direct relation compared on the target's external ID.
- A matched entity leaves the eligible count, the linked count and the gap list, in every dimension of its kind (an
  asset in two), and a score never exceeds 100%.
- Exclusion at count time: an excluded parent asset leaves its children non-orphan, and an excluded time series still
  counts for `monitoringCoverage`.
- Built-in exclusions come first, and the output with only built-in exclusions is unchanged.
- An entity matched by two rules is counted once, under the first.
- The effective rules are decided in `plan`, written once as `exclusionRule` rows, and read identically by every shard
  and by `finalize`.
- The shard tasks carry no rules, **also when the deployment has rules** (`plan` removes `exclusionRules` from the
  config it hands on), and their total size is the same with and without rules.
- A shard that reads fewer rows than the plan's count, or rows whose hash differs, fails instead of counting; with all
  rows present it counts as normal.
- With no effective rules: no `exclusionRule` rows, no count or hash in the shared block, no read in the shards, and
  shard tasks identical to today's.
- `compute_metrics` and `validate` apply the rules directly, and a single-call run and a sharded run of the same data
  and rules give the same counts. `validate` writes nothing and returns each rule's status and excluded count.
- An oversized total of rules makes `plan` fail with the cap message before anything is written, even when the file
  alone is under the cap; the app refuses an oversized file.
- A whitespace-only value counts as empty; two rules (`isEmpty` and `notEquals`) exclude "not PI, or no source".
- A custom view from the config file: a rule on its property works, and a misspelled field gives a warning with a
  capped list of the available fields.
- No rules: the output equals today's parity output, row for row.

App:

- Parsing the `exclusionRules` section: valid, wrong shape, unknown operator, repeated label.
- The run request carries the rules.
- `rule:` buckets are shown with the label of their `exclusionRule` row, built-in buckets are unchanged, and a rule
  with a count of 0 shows "matched nothing".
- Overview shows the one-line note when dimensions' current runs used different rule sets, and **not** when they used
  the same rules in a different run; a run without `exclusionRule` rows renders as before.
- The coverage hint is shown next to rules for time series.

## 11. Delivery (stacked parts, each under 500 lines with its tests)

1. **Function: rule model and matching.** Parse and validate rules, the operators, missing values, the skip logic and
   the warnings. No wiring yet.
2. **Function: apply and report.** Apply the rules at count time, write the exclusion rows (`rule:` category) and
   the `exclusionRule` rows from `plan`, have shards and `finalize` read them, carry the extra fields through the
   loader. This part may split in two (apply, then storage and reading) if it grows past the limit.
3. **Workflow and deployment.** The input, the `metricsExclusionRules` variable and its JSON-text default,
   documentation in `REFERENCE.md` (including the coverage note) and the README. Measure the workflow limits here.
4. **App.** Parse the file section, send the rules, show the rules, counts and warnings per dimension, the `rule:`
   buckets, and remove the unused mock rule code.

## 12. Follow-ups, not in this spec

- A preview of a rule's impact, as a dry-run mode of the workflow.
- Store rules in CDF and edit them in the app, with a reason, an owner and an expiry.
- Exceptions: accepted gaps that stay in the denominator and are shown separately.
- Rules on views the config file does not name.
- A warning when one rule excludes a large share of a dimension.

## 13. Decisions and open questions

Decided:

1. Text comparison is case-insensitive (case-folded and trimmed), including `externalId`.
2. Diagram annotations are in scope for rules.
3. The `exclusionCategory` column accepts free text; the category is `rule:<label>` (checked in the container).
4. The rule fields are kept by the loader only when a rule names them, as a small dictionary per row.
5. The rules of a run are recorded as `exclusionRule` rows, one per rule, written once by `plan`.
6. Rules apply to every dimension a run measures, whatever the scope.
7. The function-call data limit was measured (about 1 MB). The rules have a total size cap.
8. The rules of record are a deployment variable applied to every run; a file's rules are added to them.
9. There is no preview in this feature.
10. **Coverage:** an excluded time series still counts for "asset has a time series" (consistent with the synthetic
    exclusion today, and no rules needed in the cross-shard lookups). It is documented in `REFERENCE.md` and hinted in
    the app.
11. **Missing values:** an empty value (whitespace-only included) matches only `isEmpty`, never `notEquals` and the like.
12. **Combining:** the file's rules are added to the deployment's and cannot replace them.
13. **Per dimension:** the rules shown are those of the run that is current for the dimension on screen; rule sets are
    compared by content, and Overview notes a difference in one line.
14. **Shards cannot count with fewer rules:** `plan` passes the number and a hash of the rules, shards and `finalize`
    check them and fail on a mismatch, and `plan` keeps the rules out of the config it hands to the shards.
15. **No rules means no change in the run's mechanics:** no rows, no count or hash, no shard read, identical tasks.
16. **The single-call path** (`compute_metrics`, `validate`) applies the rules directly from its own data.
17. **The cap** is checked by the app for the file's rules and by `plan` for the total.

Still open:

- The workflow task input limit (0.2 MB per the documentation) and the workflow execution input limit are not
  measured. Measure them in part 3 and adjust the cap.
- Whether a shard can read the `exclusionRule` rows that `plan` wrote, in time (the risk in 5.3). Test in part 2.
- The exact names of the built-in kinds for `appliesTo`, taken from the function's entity kinds in part 1.
