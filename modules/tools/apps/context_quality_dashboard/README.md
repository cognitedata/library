# Contextualization Quality Dashboard

A Cognite Fusion app that shows how well a CDF project's data is **contextualised**: how completely assets,
equipment, time series, maintenance records, files, P&ID annotations and 3D objects are linked to each other.

## Overview

Contextualisation gaps are hard to see across millions of instances. This app turns them into scores per
dimension, trends over time, and lists of the exact items to fix.

**It is only half of the solution.** The app reads results; it does not compute them. The numbers come from the
backend module [`dashboards/context_quality`](../../../dashboards/context_quality/README.md), a function and
workflow that write a run log to a Records stream. **Deploy the backend first, then this app.**

```
backend (context_quality)  --writes-->  Records stream  --read by-->  this app (in Fusion)
```

## What it shows

| Page | What you get |
|---|---|
| **Overview** | One card per dimension with its headline score and trend, plus your own *configured metrics*. A **Show** control picks the default dimensions, the configured metrics, or both |
| **Dimensions** | The metrics of one dimension; open a metric to list the items behind it (first 200) |
| **Issues** | Patterns behind the gaps, for example the same missing link on many items |
| **Configuration** | Upload a YAML or JSON file naming your own data-model links and run the backend with it, and see when each result was last measured (**Last runs**) and under which exclusion rules |
| **Download unlinked (Excel)** | Every unlinked item, as Excel files for each dimension from the latest run that measured it (several files when a dimension has many items), one sheet per metric |

Filter by **facility** (an instance space) or **location** (a Fusion location filter). A score is always
*items that pass ÷ items that apply*, shown as a percentage.

## What each metric means

| Dimension | Measures | Headline metric |
|---|---|---|
| **Asset Hierarchy** | Is every asset placed in the tree? | Hierarchy completion: assets with a parent ÷ assets that are not roots |
| **Equipment-Asset** | Is equipment tied to an asset, with usable metadata? | Association rate: equipment linked to an asset ÷ all equipment |
| **Time Series** | Is each time series tied to an asset and still alive? | Time series to asset rate: linked ÷ all |
| **Maintenance Workflow** | Do work orders and notifications point to each other and to assets? | Work order to asset rate: linked ÷ all work orders |
| **File Annotation** | Are diagram annotations confident and approved? | Average confidence, approval mix |
| **3D Model** | Are 3D objects tied to assets? | 3D to asset rate: linked ÷ all objects |
| **Files** | Are files tied to assets and described? | File to asset rate: linked ÷ all files |

Each dimension also has **coverage** metrics (assets that have at least one linked item, for example time series),
**completeness** metrics (a field is filled in, for example serial number or bounding box) and **freshness**
(updated within `metricsFreshnessDays`, 30 by default).

Terms:

- **Run**: one measurement of the project. "Current" is the latest *completed* run; unfinished runs are never shown.
- **Facility**: an instance space that holds entities to measure.
- **Tier**: an optional 1-3 importance grade for assets, from the project's own type-to-tier mapping. Off by default.
- **Excluded**: items left out before counting (synthetic time series, decommissioned equipment, rules you add). Each
  exclusion is counted and shown, so nothing disappears silently.
- **Configured metric**: a link in *your* data model (`space:externalId:version` + `View.property`), counted as set or not set.
- **Not applicable**: the metric could not be measured for that scope. It is shown as N/A, not as 0%.

## What the dashboard shows after a run

A run can measure some of the checks only, so there is no single "current run". A **dimension** shows the latest
completed run that measured it, and each **configured link** the latest completed run that measured that link. The
Configuration page's **Last runs** panel, which everyone who opens the dashboard can read, says when each result was
measured and under which rules (how many were applied, and whether they came from the deployment or from the config
file).

- **A run of some of the checks leaves the rest as it was.** The other results keep their numbers and their dates.
- **Removing the file does not delete results.** A later run without a file does not measure the configured metrics; they
  keep the numbers of their last run and their dates. The config file lives in your own browser, so a colleague sees the
  same Last runs, built from the run log, and not your file.
- **Removing one link from the file does not remove it from the dashboard either.** A link stays current from the run
  that last measured it. After a run of the links that are left, it is listed under **Not in the latest configured run**
  with its own date. The dashboard cannot tell a link that was taken out of the file from one that was just not chosen
  for that run, so the wording does not say "removed".
- **The daily run measures the default metrics only** (`scope: all`, no links). Configured metrics refresh only when
  someone runs them.
- **Show** (Both, Default metrics, Configured metrics) only changes what you see. It is part of the state Fusion keeps,
  so a reload or a shared link restores it, and nothing is measured or deleted by it. The download of unlinked items
  does not follow it.

## Deployment

### Install with an AI assistant

The backend module ships a skill that installs the backend and this app as a short interview:
[`skills/context-quality-install`](../../../dashboards/context_quality/skills/context-quality-install/SKILL.md). Open
your Toolkit project in Cursor or Claude Code, then copy that folder to `.cursor/skills/` or `.claude/skills/`, or
tell the agent "follow `<org_dir>/modules/dashboards/context_quality/skills/context-quality-install/SKILL.md`". It
asks before every deploy, publish and activate.

### 0. Get the app into your project

Toolkit downloads both modules of the pack, but only the backend is deployed with `cdf deploy`. The app is a Fusion
app: you move it out of `modules/` to where you keep your Fusion apps and deploy it with the apps CLI (step 3).

```bash
# 1. Download the pack (backend and app) into your Toolkit project
cdf modules add . # select "Contextualization Quality Dashboard" (dp:context_quality)
                  # (in a Foundation project, select both modules at `cdf modules init` instead)

# 2. Move the app out of modules/ to your Fusion apps directory
mv modules/tools/apps/context_quality_dashboard <your-apps-directory>/context_quality_dashboard

# 3. Go into the app
cd <your-apps-directory>/context_quality_dashboard
```

Then follow steps 1 to 3 below. Deploy the backend from your Toolkit project first (`cdf build && cdf deploy`).
If you leave the app in `modules/`, `cdf build` also picks it up; the dummy `auth/` group in this module only exists
so that Toolkit accepts it. Do not rely on it for access: users get access from the backend's
`consumer_context_quality_dashboard_dev` group.

### Prerequisites

This app is the **Contextualization Quality Dashboard App** module of the **Contextualization Quality Dashboard** pack (`dp:context_quality`), next to
the **Dashboard Backend** module. Both modules are also part of the **Foundation Deployment Pack** (`dp:foundation`),
whose persona groups let users open this app. To see results, users still need the backend's dashboard-users group
(`metricsDashboardGroupName`, IdP group `CQ_DASHBOARD_GROUP_SOURCE_ID`).

- The backend [`context_quality`](../../../dashboards/context_quality/README.md) is deployed and has completed
  at least one run. Until then the app shows a first-run screen where you start one (see "Start a run").
- Node.js 20+ and npm.
- A Fusion user in the target project with the backend's `consumer_context_quality_dashboard_dev` group (read access
  to the stream, schema and the Excel files). To start runs from the app, the user also needs permission to run workflows
  (see the backend README, "Running with a config file").
- To deploy the app: the `apphosting:read` and `apphosting:write` capabilities in the target project, for the user or
  the client that deploys. Without them `apps deploy` stops with `Missing capability: AppHosting:WRITE` (403). Users
  who only open the app need `apphosting:read` and `apphosting:run`; the backend's `consumer_context_quality_dashboard_dev`
  group already grants both for this app.

### 1. Point the app at your project

The app has no project hard-coded. Two files decide where it runs:

**`app.json`**: your Fusion organisation and CDF project. The first entry in `deployments` is used for local
development; `apps deploy` uses it too unless you pick another with `-d`.

```json
"deployments": [{
  "org": "<your Fusion organisation>",
  "project": "<your CDF project>",
  "baseUrl": "https://<your-cluster>.cognitedata.com",
  "deployClientId": "",
  "deploySecretName": "<ENV_VAR holding the deploy client secret, only for non-interactive deploys>"
}]
```

**`.env.local`**: which backend to read. Copy `.env.example` and keep the defaults unless you renamed resources
in the backend's `config.<env>.yaml`.

| Variable | Default (backend defaults) | Meaning |
|---|---|---|
| `VITE_QUALITY_BACKEND` | `cdf` | `cdf` reads the backend; `mock` shows sample data with a "Demo mode" banner |
| `VITE_CQ_STREAM_ID` | `context_quality_metrics` | the Records stream (`metricsStreamExternalId`) |
| `VITE_CQ_SCHEMA_SPACE` | `sp_context_quality_metrics` | the schema space (`metricsSchemaSpace`) |
| `VITE_CQ_WORKFLOW_ID`, `VITE_CQ_WORKFLOW_VERSION` | `wf_context_quality_metrics`, `v1` | the workflow behind **Run with this file**. Leave both out for a read-only app |
| `VITE_CQ_WINDOW_DAYS` | stream limit, max 90 | most days of history to read |
| `VITE_CQ_AUTO_START_FIRST_RUN` | off | `true` starts the built-in checks by itself on the first visit |

Vite inlines these at build time, so they must be set when you run `npm run dev` or deploy. For several
environments, create `.env.<name>` and run `vite --mode <name>`.

### 2. Run locally in Fusion

```bash
npm install
npx @cognite/cli apps setup-https   # once: trusted local HTTPS certificate (mkcert)
npx @cognite/cli auth login         # sign in to your project
npm run dev                         # https://localhost:3004, opens your project in Fusion
```

`npm run dev` prints a **Fusion** URL built from `app.json` and opens it. Always use that URL (not bare
`localhost`); Fusion loads your local server inside the project, with your own sign-in. No backend yet? Run
`npm run dev:mock` for sample data.

| Problem | Fix |
|---|---|
| "Connection timed out" in Fusion | Keep `npm run dev` running; run `setup-https`; use the URL it printed |
| Port 3004 in use | Stop the other process; the port is fixed because Fusion embeds it in the URL |
| Configuration screen instead of the app | `.env.local` is missing or `VITE_CQ_*` are empty |
| "No run yet" | No completed run exists. Start one from the dashboard (see "Start a run") or in CDF |
| A run failed right after deploying the backend | The function was still building. Wait until it shows as ready in Fusion, then run again |

### Start a run

The dashboard never starts a run by itself. The app needs `VITE_CQ_WORKFLOW_ID` and `VITE_CQ_WORKFLOW_VERSION`
(set in `.env.example`) and a user who may run workflows.

Every run is started from one place, the **Run setup** dialog. The run buttons only open it, with their choices made.
In the dialog you choose:

- **Default metrics:** all dimensions, a choice of dimensions, or none.
- **Configured metrics:** all links of your config file, a choice of links, or none. They need a valid config file; the
  dialog says how the file's links compare with the links that are on the dashboard now.
- **Exclusion rules:** the rules of your config file, each with a check box. Untick one to leave it out of this run. The
  deployment's rules always apply. A rule that has nothing to act on in this run is marked.

The dialog also says in a few sentences what the run does and what it leaves as it was, and it refuses a run that
measures nothing or one that is started while another is going on.

- **First run:** on a project with no completed run, the Configuration tab opens a first-run screen with one card. It
  says what a configuration file can hold (extra links to measure, and exclusion rules), and has a place to upload or
  paste one; the file is optional. Press **Run setup**, check the choices, then **Start run**. With a valid file the
  dialog opens with its links chosen. The status shows *Running*, and the results appear in Overview when it completes.
- **Later runs:** on the Overview and Dimensions pages, **Refresh** re-reads the latest results; use the run button on a
  dimension page to re-measure that dimension, or the one on a configured view to re-measure its links. In
  **Configuration**, upload a YAML or JSON file of your own `space:externalId:version` models and `View.property` links,
  then press **Run with this file** to open the dialog with every dimension and every link chosen. To measure only the
  configured metrics, choose *None* for the default metrics.
- **If it fails:** open **Run notes** for the reason. A run started right after deploying the backend can fail
  because the function is still building; wait until it is ready and run again.

The run executes as you, so you need `workflowOrchestrationAcl` write and `sessionsAcl` create, plus
what the backend's function group holds (see the backend README, "Running with a config file").
Set `VITE_CQ_AUTO_START_FIRST_RUN=true` only if you want the first visit to start the built-in checks itself.

### 3. Deploy and publish to a CDF project

```bash
npm test && npm run build                 # checks, with the same .env.local
npx @cognite/cli apps deploy --interactive   # build and upload as a DRAFT version
npx @cognite/cli apps publish . --interactive   # DRAFT -> PUBLISHED
npx @cognite/cli apps activate . --interactive  # make it the active version users open
```

Without `--interactive`, `deploy` uses the client credentials named in `app.json` (`deployClientId`,
and the environment variable named by `deploySecretName`). Raise `versionTag` in `app.json` for each release.
`apps status` shows the state of the current version. In CI, give the build step the `VITE_*` variables: a build
without them only shows the configuration screen.

## Module Structure

```
context_quality_dashboard/
├── src/
│   ├── features/       # overview, dimension, issues, configuration, runs, shell
│   ├── services/       # CDF Records, workflow and export clients
│   ├── i18n/           # English and Japanese text
│   └── mock/           # sample data for dev:mock and tests
├── auth/               # dummy group, only so Toolkit accepts the module
├── app.json            # Fusion app + deployment targets
├── manifest.json       # network permissions
├── .env.example        # backend configuration
├── module.toml
└── CLAUDE.md           # coding standards for this app
```

Develop with `npm test`, `npm run lint` and `npm run build`.

## Support

- Backend, run log and access groups: [`dashboards/context_quality`](../../../dashboards/context_quality/README.md).
- Fusion apps CLI: `npx @cognite/cli apps --help`.
- Questions: `#topic-deployment-packs` on Slack.
