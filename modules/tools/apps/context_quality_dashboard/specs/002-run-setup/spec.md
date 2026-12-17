# Spec 002: Run setup

Ticket: none yet (to be filled in).
Status: built, parts 1 to 6 (section 11), on the branch `feat/cq_run_setup_spec`. Where what was built differs from the
first draft, the section says so ("As built").
Depends on: spec 001, exclusion rules (PR #531). This work is **stacked on #531**: its branch is cut from `AT-187`, and
its pull requests target that branch until #531 has merged, then `main`. Nothing in it waits for #531 to be merged
before it is built (section 11).

## 1. Summary

Let a person choose, on one screen, **what a run measures** (default metrics, configured metrics, or both) and **which
exclusion rules it uses**, and make the dashboard say plainly **what every number on it came from**. Today these
choices are spread over several buttons and are partly implicit, so people cannot tell what a run will do or what the
dashboard is showing.

## 2. The problem today

All of this is how the app and backend behave on `main` and on the exclusion-rules branch.

1. **The choice is spread over several buttons.** First-run screen ("Run built-in checks"), Configuration ("Run with
   this file" = every dimension *and* the configured metrics), the "Rerun contextualization checks" selector
   (pick dimensions and/or configured metrics), a run button per dimension. They all end in the same run input, but a
   person has to know which button means what. "Run with this file" cannot run the configured metrics alone, although
   the backend can (`scope: "configured"`); only the selector can.
2. **What the dashboard shows is a mix of runs, and the configured metrics are a finer mix.** A dimension's number comes
   from the latest complete run that covers it, and Overview already says "measured X" on a dimension card that is
   older than the freshest run. The configured metrics are current **per link**: each link (a `View.property` of a
   model) comes from the latest complete run that measured that link (`QualityStreamReader.currentExtraLinks()`, which
   records the run of each link in `runOf`). A run of one view leaves the other links on older runs. The configured
   section shows no date at all.
3. **The rules note ignores the configured metrics.** The Configuration page and the Overview note summarise the rules
   of the runs behind the dimension cards. After a rerun without a file they can say "No exclusion rules were used by
   the latest runs" while the configured metrics came from a run that used rules.
4. **The file lives in one browser.** The config file is kept in the browser's local storage (`context-quality.run-config-file`).
   A colleague has no file, and cannot tell what the configured metrics were measured with, although the run log
   holds it.
5. **Removing the file has no defined meaning.** Nothing says what the dashboard should show for the configured
   metrics after a run without a file.
6. **A link removed from the file never leaves the dashboard.** Because a link stays current from whichever old run last
   measured it, deleting one link from the file changes nothing on screen.
7. **The daily run never measures configured metrics.** The schedule's input is `extraLinks: []`, `scope: all`. Configured
   metrics refresh only when a person runs them.
8. **No way to hide what you do not use.** A team that never wants the default metrics (or never the configured ones)
   still sees both.

## 3. Scope

In scope:

- A **Run setup dialog** that is the single way to start a run from the app: measure default metrics (all, some, or
  none), measure configured metrics (all links, some, or none), and which of the file's exclusion rules to use.
- A **"Last runs" panel** on the Configuration page, readable by everyone, that shows for each dimension and for each
  configured view or link when it was measured, with what, and which configured links were not in the latest
  configured run.
- A **"Show" control** (default, configured, or both) that hides the metrics a person does not want to see.
- Defined behaviour when the file is removed, when a link is removed from it, or when it differs from what was measured.

Out of scope (section 12):

- Saving the run setup in the project, and the schedule using it.
- A switch to run without the deployment's rules.
- Deleting old results, and telling a link that was removed from one that was just not selected.
- A preview of what rules would exclude.
- Any change to the function, the workflow or the run log (the `source` of a rule row is added by PR #531).

## 4. Concepts

- **Dimension group.** One of the seven dimensions (`asset-hierarchy`, `equipment-asset`, `time-series`,
  `maintenance`, `files`, `model-3d`, `file-annotation`). Its *current run* is the latest complete run whose scope covers
  it.
- **Configured link.** One `View.property` of a model (`space:externalId:version`). Its *current run* is the latest
  complete run that measured that link. Different links of one file can have different current runs. The links are
  shown grouped by model and view.
- **Run setup.** The choices for one run: which dimensions, whether the configured metrics (and which links), and
  which of the file's rules. A run setup is turned into the run input the workflow already takes (section 6.2). It is
  not stored anywhere except in what the run itself records.
- **Config file.** The YAML or JSON the person uploaded: models and links, and optionally rules (spec 001). It is
  needed to measure configured metrics or to add rules. It stays in the browser as today.
- **Shown set.** Which kinds the person wants to see: both, default only, or configured only. A view choice. It
  changes no run and deletes nothing.

## 5. User stories and acceptance scenarios

**U1: default metrics only.** I have no file and press Run. Only the default dimensions are measured. The configured
metrics, if there were any, keep the numbers of their last runs, with their dates.

**U2: configured metrics only.** I have a file and choose "configured metrics" and no dimensions. The run measures the
links only (`scope: configured`). The dimension cards keep their last numbers.

**U3: rules without configured metrics.** My file has exclusion rules and no links (or I switch the configured metrics
off). The run measures the default dimensions and the rules apply to them. A rule on a custom view is marked "not used
in this run".

**U4: I remove the file and rerun.** The run measures what I chose, without a file. The configured metrics are not
re-measured and not deleted. Each keeps its own date ("measured 30 Nov"), and the Last runs panel lists the models,
views and links they were measured with and the rules those runs used.

**U5: I remove one link from the file and rerun everything.** The run measures the links that are left. The removed
link is not in this run, so the panel lists it under **"Not in the latest configured run"**, with the date it was last
measured. It is not called "removed", because the dashboard cannot tell that from "not selected" (section 12).

**U6: a colleague opens the dashboard.** Without any file, they see the same Last runs panel: the configured views and
links with their dates, and the rules their runs used, with where each rule came from. The dialog tells them the
configured metrics need a file.

**U7: I only care about one kind.** I choose Show: "Configured only". The default cards and the pages built from them
are hidden. After a reload, or from a shared link, the same choice applies. Choosing "Both" brings everything back;
nothing was deleted.

**U8: first run.** On a project with no run, the same dialog opens with the default dimensions ticked and the
configured metrics off. It replaces the separate first-run button.

**U9: what will this do?** Before I press Start, the dialog says in one sentence what the run measures, which rules
it uses, and what it leaves as it is.

## 6. Behaviour

### 6.1 The Run setup dialog

```
Run setup
  Default metrics
    (•) All dimensions   ( ) Choose…   ( ) None
  Configured metrics                      file: spec.yaml (4 links, 2 models)
    (•) All links        ( ) Choose…   ( ) None
    Compared with the links on the dashboard now: 1 new, 2 not in this file
  Exclusion rules
    Deployment rules (always apply): 3, as the latest run used them
    From the file:
      [x] Test assets          assets
      [x] Spare pumps          Pump           (not used in this run)
  This run measures all default dimensions. It uses 1 rule from the file and the deployment's rules.
  The configured metrics keep their last numbers (measured 30 Nov).
                                                   [Cancel]  [Start run]
```

- **At least one thing** must be measured: default (all or some) or configured (all or some). Otherwise Start is off.
- **Configured metrics need a valid file with at least one link.** With no file the options are off and say why. An
  invalid file shows its errors (the existing validation) and Start is off.
- **Rules.** The deployment's rules always apply (spec 001, US6: a number does not depend on who started the run), so
  they are not choices. The dialog says how many the latest run used, counting the rule rows whose `source` is
  `deployment` (the app cannot read module variables). The file's rules are listed with a check box each, all ticked.
  An unticked rule is not sent. A rule is marked "not used in this run" when its target is not measured: a built-in
  kind needs a run that includes a dimension of that kind (the table of kinds and dimensions in spec 001, section 5.1;
  a kind can feed more than one dimension) or a configured link on its Core view; a custom view needs a configured link on
  that view. This is a hint; the run's own warnings ("matched nothing", "skipped") remain the authority.
- **The file for its rules only.** A file with rules and no links is valid. It is sent for its rules when the
  configured metrics are set to "None".
- **Compared with the links on the dashboard now.** The set of `model | View.property` links in the file is compared
  with the set of **all links that are current** (the union across their runs), not with one run. It says how many links
  of the file are new (never measured) and how many current links are not in the file. This is information, not a
  warning: a run of one view leaves the other links out on purpose.
- **The summary sentence** is built from the choices, in the person's language.
- **Disabled** while a run is in progress (as today) and without the run permissions (as today), with the reason.
- Dialog choices are local to the dialog and are not host-synced (they are an in-flight form).

### 6.2 From the setup to the run input

No backend change: the run input is the one the workflow takes today (`REFERENCE.md`, "Running some dimensions only").

| Default metrics | Configured metrics | `extraLinks` | `scope` |
|---|---|---|---|
| all | none | `[]` | `{dimensions: "all", configured: false}` |
| all | all | the file's links | `{dimensions: "all", configured: true}` |
| some | none | `[]` | `{dimensions: [...], configured: false}` |
| some | all or some | the chosen links | `{dimensions: [...], configured: true}` |
| none | all or some | the chosen links | `{dimensions: [], configured: true}` |
| none | none | not allowed | not allowed |

`exclusionRules` is the ticked rules of the file, or `[]`. `planning` is `{}`.

*Breakdowns (AT-205):* a model entry of the file may also list `breakdowns`: `{link, by, boundaries?, top?}`, a link
split by a property of the same view (text by value, a number or a date by the ranges between `boundaries`). The entry
is sent as it is in `extraLinks`, carrying the breakdowns of the links the run measures. The app only checks the shape
of a breakdown; the function checks it against the view, and fails the run when the property is missing, a relation or
a list.

### 6.3 Entry points

The dialog is the only way to start a run. Existing entry points open it, with the choices they mean already set:

| Today | After |
|---|---|
| First-run "Run built-in checks" | opens the dialog: all default dimensions |
| Configuration "Run with this file" | opens the dialog: all default dimensions and all links |
| "Rerun contextualization checks" selector | removed; the dialog covers it |
| A dimension's run button | opens the dialog: only that dimension |
| A configured view's run button | opens the dialog: only that view's links |

The existing confirm text about cost and load ("a run reads the data of every facility space...") moves into the dialog.

**As built.** The first-run screen has one card, with the place for the config file, a line on what the file can hold, and a single **Run setup** button that opens the dialog (all dimensions, and all links when the file is valid). The earlier two buttons, "Run built-in checks" and "Run additional checks", and the "Skip for now" step are gone. The opt-in
auto start of the first run (`VITE_CQ_AUTO_START_FIRST_RUN`) still starts the default checks itself, without the dialog.
**Run with this file** is no longer disabled when the file matches the links on the dashboard, as it was: the dialog says
how they compare, and a person may want to measure them again. While a run started here is going on, every run button
shows "Running"; while another run is going on they are disabled, with the reason.

### 6.4 The Last runs panel

On the Configuration page, readable by every dashboard user. It has two parts.

**Dimensions.** One row per dimension: the date of its current run, and the rules that run used.

**Configured metrics.** *As built:* the links of the newest run that measured any configured link are in blocks by model
and view, each link with its date, under "Latest configured run: <date>" and the rules of that run. The links whose
current run is an earlier one (so, after a run of one view, the links of the other views) are listed apart, under
**"Not in the latest configured run (N)"**, collapsed by default, each with its own date, with a note that a run of some
links leaves the others out on purpose. The wording says what is true (the link was not in the newest configured run),
not why. There is no range of dates: the split above makes it unnecessary.

| Part | Measured | Used |
|---|---|---|
| Asset hierarchy | 3 Dec 04:00 | 1 rule applied |
| ... | | |
| Configured: `Pump.valve`, `Pump.site` | 30 Nov 15:12 | 2 rules |
| Not in the latest configured run: `Valve.line` | 12 Nov | |

**Rules** come from each run's `exclusionRule` rows (spec 001), with where each came from (`source`: deployment or file),
so the panel can say "2 rules from the deployment, 1 from the file". The panel replaces the Configuration page's "rules
used by the latest runs" note and the source of the Overview note, so the configured links are no longer left out.

### 6.5 What marks a result as older

- **Every result shows its date**: each dimension (as Overview does today for a card older than the freshest run), and
  each configured view and link (new).
- **There is no "not part of the latest run" badge.** The daily schedule runs `scope: all`, which has no configured
  metrics, so a badge on "the latest run does not include them" would be on every day from the first scheduled run and
  would stop meaning anything. The date, and the "Not in the latest configured run" list, say what is true.
- **One real warning remains:** when the file in this browser differs from the links on the dashboard (section 6.1),
  the Configuration page says so next to the file, in the same words as the dialog.
- **Rule sets.** Where the runs behind the groups used different rule sets, Overview says so in one line, naming the
  groups, and for configured metrics naming the views whose links come from runs with other rules. Rule sets are
  compared by content, as in spec 001.

### 6.6 The Show control

- A segmented control on Overview: **Both**, **Default**, **Configured**. Default is Both.
- **Default** hides the configured section on Overview and the configured entries in the Dimensions page switcher.
  **Configured** hides the dimension cards, and the pages built from the default dimensions only: Dimensions for built-in
  dimensions and Issues (which has no configured data) are removed from navigation. *As built:* the Issues tab is left
  out and the Dimensions tab stays, because the configured views are read there; its switcher offers the configured
  views only, or the default dimensions too when there are no configured views to offer instead. A link to a page the
  choice has taken out of the tabs opens the Overview. Alerts exists only in the demo
  (`CDF_CAPABILITIES.alerts` is false for the real backend), so it is not affected there. Nothing is hidden if the shown
  kind has no results yet; an empty state explains how to measure it.
- **The Excel download of unlinked items does not follow Show.** It is the export of a run, with every dimension in it,
  and hiding part of it would be confusing.
- It is a person's own view choice. It lives in the host-synced state (`HostSyncedState.show`), so a reload or a shared
  link restores it. It does not change what is measured and nothing is deleted.
- A project-wide default would need shared storage (section 12).

### 6.7 Exclusion rules and the two kinds of metric

Which kind of metric a rule affects follows from its `appliesTo` (spec 001): a built-in kind affects the dimensions that
count it and the link counts of its Core view; a custom view affects its link counts. There is no extra "apply to
default / configured / both" switch: choosing the kind in the rule is that choice. The dialog shows the effect through
the "not used in this run" hint and the Last runs panel shows the rules each run used.

### 6.8 The scheduled run

Unchanged: `extraLinks: []`, `scope: all`, the deployment's rules. The Last runs panel and the dialog state, in one line,
that the daily run measures the default metrics only, so configured metrics refresh only when someone runs them. Because
there is no badge (section 6.5), the daily run does not make the configured metrics look wrong.

## 7. Data

Reads only. Everything shown comes from the run log as it is:

- the `complete` marker records a run's **scope** and its time. The app derives the current run of each dimension from
  all complete runs (`currentRuns()`), and the current run of each configured link the same way
  (`currentExtraLinks()`). The marker does not record either;
- the `extraLink` rows: models, views, properties of a run's configured links, and their counts;
- the `linkBreakdown` rows (AT-205): one per bucket of a breakdown. `dimensionId` is `model/View` and `metricId` the
  link's property, as for `extraLink`; `subKey` is the property split by, `entityLabel` the bucket and `entityId` its
  place in the order of the buckets. The metric's page shows them, from the run its link is current as of, under the
  filters. No new container property;
- the `exclusionRule` rows (spec 001): the rules a run used, each with its `source` (`deployment` or `file`), which PR
  #531 writes from the first run.

No new view, container, space or capability. The file stays in the browser. Nothing new is written to the stream.

*As built:* the exclusion rules the app reads (`getExclusionRules`) now also read the run behind each configured link, as
a set of rules of its own (or part of the set of a run that measured dimensions too), and a new read,
`getConfiguredLinkRuns`, gives each current link with the time of its run.

## 8. App

- `features/runs/runSetup.ts` (new, pure): the run setup type, validation (at least one thing, file needed), the
  "not used in this run" hint, the comparison of the file's links with the current links, the summary text parts, and
  the mapping to `RunInput` (replaces the `RunRequest` variants `everything`, `dimensions`, `configured`, `dimension`,
  `configuredView` and `selection` once all entry points use it).
- `features/runs/RunSetupDialog.tsx` and `useRunSetupViewModel.ts`: the dialog. Aura components, ViewModel pattern, state in
  a provider, no `as` casts.
- `features/configuration/LastRunsPanel.tsx` and its view model: the panel; reads each dimension's current run, each
  link's current run (`runOf`) and the rule rows of those runs.
- `app/state`: `show: 'both' | 'default' | 'configured'` in `HostSyncedState`, an action, parse and sync.
- `features/shell`, `features/overview`, navigation: the Show control, and hiding by the shown set; a date on the
  configured section.
- `services/cdf/metricRows.ts`: `ExclusionRuleRow` gets `source`, read from the rule's definition.
- Remove: the "Rerun contextualization checks" section (`RerunConfigurationSection`, `RerunSelectionCard`,
  `useRerunViewModel`, `RerunSelectionFooter` and their tests) and the first-run run button, after the dialog replaces
  them.
- `en.json` and `ja.json` for every new string.
- READMEs and `REFERENCE.md`: the run choices, what "current" means for a dimension and for a link, what removing the
  file or a link does.

## 9. Compatibility and risk

- **No backend change** in this spec, so no redeploy of the function is needed. The run input is one the workflow already
  accepts. Runs written before PR #531 have no `source` on their rule rows (they have no rule rows at all); the panel
  shows "unknown" for a rule without one.
- **A browser still has a stored file.** It is read as today.
- **Removing the rerun selector** removes a UI someone may use. The dialog must cover every case it covered: one or
  more dimensions, one or more configured links, both (tested, section 10).
- **Stacked on PR #531.** If #531 changes in review, this branch is rebased onto it. #531 merges first. When it is
  squash-merged, the stack is rebased onto `main` (`git rebase --onto main <old AT-187 tip> <branch>`) and the pull
  requests are retargeted.
- **Hiding is not deleting.** The Show control must never write to the run log or to the file.
- **Risk: "Not in the latest configured run" read as "removed".** The wording and the date say what is true. The panel
  also says that a run of some links leaves the others out on purpose.

## 10. Testing

Test first. Unit tests for `runSetup.ts`; component tests for the dialog and the panel; a state test for `show`.

- Mapping: every row of the table in 6.2, and "none and none" is refused.
- Validation: configured with no file, with an invalid file, with a file of rules only.
- Hint: a rule whose target is and is not measured, for each kind of `appliesTo`, including a kind that feeds two dimensions.
- Comparison: links new, links current but not in the file, equal sets, no current links, links current from different runs.
- Dialog: summary text for several setups; unticked rules are not sent; the deployment rules are counted from the rows of
  the latest run; disabled while a run is in progress and without permission; every entry point opens it with the right choices.
- Panel: links from different runs show their own dates; after a run of one view, the links of the other views are listed
  under "Not in the latest configured run" with their dates, and the panel says that a run of some links leaves the others
  out on purpose; a run without a file leaves every configured link with its date, and none is listed as left out of a
  configured run that did not happen (U4); a link left out of a full run is listed (U5); a user with no file sees the
  current links (U6); groups with different rule sets are named in the Overview note; a rule row without `source` is "unknown".
- Show: each value hides the right sections and pages; the value survives a reload (host-synced); "Both" restores all;
  the download of unlinked items is not affected.
- Everything the removed rerun selector did is covered by a dialog test.
- `backendBoundary.test.ts` still passes: no new endpoint.

**Human-run checks** on a dev project (the agent does not run these):

1. Run each row of the table in 6.2 and check what the dashboard shows and what the Last runs panel says.
2. Run with a file, then rerun the default dimensions without it: the configured links stay, with their dates.
3. Run one view of a file, then check that the other links keep their dates, are listed under the neutral heading, and
   that the panel does not call them missing or removed.
4. Remove one link from the file and run all: it appears under "Not in the latest configured run".
5. Open the dashboard as a user with no stored file: the Last runs panel shows the current links and the rules' sources.
6. A file with rules only: the default dimensions use the rules, a rule on a custom view is marked unused.
7. Set Show to each value, reload, open a shared link.

## 11. Delivery

Stacked parts, each under about 500 lines with its tests. This differs from spec 001 on purpose: that feature was one PR
because one merge shipped all of it, with no state in between. Here every part leaves the app working, and the parts
are separate in what they change, so smaller PRs are easier to review.

The parts are built on top of #531 (section 9), so every part can be started now, including the ones that show or choose
rules. All of them merge after #531.

| Part | What | Uses rules from #531? |
|---|---|---|
| 1 | Pure logic: `runSetup.ts` (mapping, validation, the rule hint, the comparison of links) with its tests. No UI | Yes (the hint) |
| 2 | The dialog (without the rules section) and the entry points; the rerun selector and first-run button removed; i18n | No |
| 3 | Rules in the dialog, and `source` in `metricRows.ts` | Yes |
| 4 | The Last runs panel: dimensions and configured links with dates, the "Not in the latest configured run" list | No |
| 5 | The rules column of the panel, the Overview rules note | Yes |
| 6 | The Show control | No |
| 7 | Docs | With the parts they describe |

## 12. Follow-ups, not in this spec

- **Save the run setup in the project**, not in one browser, so the schedule and everyone use the same setup. It
  needs a place to keep it (a file, or a Records row), who may change it, and permissions. It would also let the
  dashboard tell a link that was removed from one that was just not selected, because the setup would say which links
  are meant to be measured. Until then, the scheduled run measures the default metrics only.
- **A project-wide "Show" default**, which needs the same shared storage.
- **"Run without the deployment's rules".** Left out on purpose: it would make two runs of the same data differ by who
  started them, against spec 001 (US6).
- **A preview of what rules would exclude** (a dry-run mode of the workflow).
- **Start from the current links:** a button for a user with no file that builds a file from the current links. With
  `source` on the rule rows it could also include the rules whose source is `file`, and leave out the deployment's, so
  that a file never repeats a deployment rule and collides on its label.
- **Edges as configured links.** Today a configured link must be a direct relation.

## 13. Decisions and open questions

**Decisions made here (please confirm):**

1. The dialog is the only way to start a run; the rerun selector is removed.
2. There is no "not part of the latest run" badge. Every result shows its date, and configured links not in the newest
   configured run are listed under a neutral heading.
3. Configured metrics are current per link, and the panel and the comparison work on links, not on a run.
4. Show is a per-person choice in the host-synced state, not project-wide. It does not affect the download of unlinked items.
5. Exclusion rules are chosen per rule from the file with check boxes. There is no "rules off" switch and no
   per-metric-kind switch; the rule's `appliesTo` decides. The deployment's rules are shown as a count from the latest run's rows.
6. The schedule is unchanged.
7. The work is delivered in stacked parts, not as one PR.

**Open questions:**

1. **Ticket key** for this work.
2. **"Start from the current links"** (section 12): in this spec or a follow-up?
3. **Japanese text** needs review by a Japanese speaker before merge.
4. **The "Not in the latest configured run" list:** is a collapsed list enough, or should a link that has not been measured
   for a long time (for example longer than the freshness window) be marked more strongly?
