# Operations Summarizer

Fusion app that turns CDF operational data into short written summaries and optional podcasts, with a config node, a Cognite Function, and a helper agent.

## Overview

Operations teams use this module to summarize assets, files, work orders, time series, and equipment over a chosen period, keep that history in CDF, and compare a new run with a saved baseline.

Project settings live on one config node. The app bundle does not contain spaces, prompts, or limits. `cdf deploy` overwrites that node, including edits made in Fusion. Two installs of this app in one project are not supported.

Product background: [PRD.md](./PRD.md), [SPEC.md](./SPEC.md), [App-Brief.md](./App-Brief.md).

## Module Components

- **Config data model** — schema space `dm_sol_ops_summarizer_app`, data model `OpsSummarizerConfig_SOL`, view and container `OpsSummarizerConfig`, and the config node `ops_summarizer_config` in `inst_ops_summarizer_app_config`.
- **Summary space** — `ops_summaries`, for summary files, test reports, podcast files, and the function code upload. This space is shared with the Operations Dashboard. Do not `cdf clean` this module or `cdf deploy --drop` it. The space holds user data.
- **Function** — `Operations_Summarizer_Function_v2`. The code directory name matches that externalId. `handler.py` generates summaries. A call with `task: podcast` runs `podcast_handler.py` in the same directory.
- **Agent** — backup Atlas AI agent. Its externalId is the `ops_agent_external_id` variable (default `operation_summarizer_helper_agent`), stored on the config node as `agent.externalId`. The app and the function look the agent up by that ID only. Config nodes deployed before this field existed fail validation until the module is redeployed. An agent created earlier under a project-prefixed or name-matched ID is no longer used and can be deleted.
- **Fusion app** — Vite/React app in `src/`, deployed with `@cognite/cli`.

These identifiers are literals in the YAML, in `src/config/configLocation.ts`, and in `app_config.py`. Do not rename them without a matching app and function release.

| Resource | Identifier |
| --- | --- |
| Schema space | `dm_sol_ops_summarizer_app` |
| Instance space | `inst_ops_summarizer_app_config` |
| Data model | `OpsSummarizerConfig_SOL` (version is `ops_config_version`) |
| View and container | `OpsSummarizerConfig` |
| Config node | `inst_ops_summarizer_app_config` / `ops_summarizer_config` |
| Summary space | `ops_summaries` |
| Function | `Operations_Summarizer_Function_v2` |

`schemaVersion` on the node is the content shape (currently `1`). Renaming or removing a key inside a section needs a `schemaVersion` bump and a matching app and function release. Bump `ops_config_version` only when a top-level property is added or changed, and bump the view and data model together.

Prompts, agent instructions, timezone offset, default period, and persona presets live on the config node. The Space and function YAML both read the `ops_summaries_space` variable, so the summary space is set in one place.

Likely-to-change values are in [default.config.yaml](./default.config.yaml). Set `ops_data_instances_space` to the instance space that holds the source data to summarize; the function scopes source data queries to `spaces.dataInstances` from the config node. `ops_agent_model` and `ops_agent_name` are shared by the config node and the agent. `limits.instanceQueryLimit` must stay from 1 to 1000.

This module ships an app-user auth group, `auth/apps.operations-summarizer.Group.yaml`. Set its `sourceId` to your identity provider group. It grants what the app and the function (which runs with the caller's session) need: agents read and run, data model read, `dataModelsAcl` READ/WRITE on `ops_summaries`, instance read on the config and source spaces, instance read/write on `ops_summaries`, files read/write, functions read/write, and sessions. It does not grant `agents:write`; put that in a separate admin group so someone can create the agent when it is missing. Adjust the group if you scope access differently:

- **App users** need `dataModels:read` on `dm_sol_ops_summarizer_app` and `dataModelInstances:read` on `inst_ops_summarizer_app_config`.
- **Config editors** need `dataModelInstances:write` on `inst_ops_summarizer_app_config`. Summary writers must not receive write on that space.
- **The function caller** needs read on the config model and read/write on `ops_summaries` (including `dataModelsAcl` READ/WRITE on `ops_summaries`), plus `functions:read` and `functions:write` on `Operations_Summarizer_Function_v2`. Podcast generation uses the `ops_podcast_` external-ID prefix in that space.
- **The deploy principal** needs write on the schema space and the config instance space, and rights to create or update the function and the agent.

The config node holds no secrets.

## Deployment

### Prerequisites

- [Cognite Toolkit](https://docs.cognite.com/cdf/deploy/cdf_toolkit/) 0.9.37 or later. Agents still need the alpha flag:

```toml
[alpha_flags]
agents = true
```

- Node.js 22.12+ and npm 11.10+, for the Fusion app.
- Python 3.13, for the function (runtime py313) and its tests.
- A CDF project and a principal that can deploy data models, functions, and agents.

### Add to an existing Toolkit project

From the project directory:

```bash
cdf modules add
```

Select the **Operations Summarizer** deployment pack (dp:operations_summarizer). Toolkit copies [default.config.yaml](./default.config.yaml) into your `config.<env>.yaml`. Set `ops_data_instances_space` to the space that holds your source data. The default, `inst_data`, is a placeholder, and a wrong value points the function's source data queries (`spaces.dataInstances`) at the wrong space. Optionally change `ops_agent_external_id`. Then build, check the plan, and deploy from the project root:

```bash
cdf build -c config.<env>.yaml -m modules/tools/apps/operations_summarizer
cdf deploy --dry-run --verbose
cdf deploy
```

Review the dry-run output before deploying:

- The function is deleted and recreated whenever its code or runtime changes. This is expected.
- The config node shows as updated when any config value differs, including `dataInstances`. Check that it names your source-data space.
- The agent is created if it does not exist yet.
- Spaces, container, view, and data model show as unchanged on a redeploy.

Build from the module as installed by `cdf modules add`, not from a development checkout. Toolkit scans every YAML file under the module directory. A checkout with `node_modules/`, `qa/node_modules/`, or old `qa/toolkit` build copies reports `INVALID-FILE-SUFFIX` and `MISSING-FILE-SUFFIX` errors from third-party files. Remove those directories, or build from a copy without them.

> **Note:** If you ran `npm ci` or `npm install` in the module before deploying, `node_modules/` will cause these warnings and errors. Delete `node_modules/` (and `qa/node_modules/`) before `cdf build` and `cdf deploy`. Reinstall it afterwards to deploy the Fusion app.

Deploy this module before the Fusion app. The same app bundle can run in every project. Each project has its own config node.

### Start from scratch

```bash
cdf modules init .
cdf modules add
```

`cdf modules init` overwrites modules in the current directory. Run it in an empty project directory, or commit your project first. Enable the agents alpha flag, set `ops_data_instances_space`, then `cdf build` and `cdf deploy` as above.

### Deploy the Fusion app

Edit [app.json](./app.json). Set `deployments[].org`, `project`, and `baseUrl` for the target project, and provide the deploy client id and secret name that `@cognite/cli` expects. Then, from this directory:

```bash
npm ci
npm run deploy
```

`npm start` opens the app in Fusion against the project you are logged into. The first run may ask to install a locally trusted certificate.

Local function runs load `functions/Operations_Summarizer_Function_v2/.env` when that file exists (`CDF_PROJECT`, `CDF_URL` or `CDF_CLUSTER`, and either `CDF_TOKEN` or client-credentials variables). The config node must already be deployed.

```bash
python functions/Operations_Summarizer_Function_v2/run_local.py
```

From the repository root, the function is a uv workspace member. Run its tests with:

```bash
uv run --package operations-summarizer-function pytest modules/tools/apps/operations_summarizer/functions/Operations_Summarizer_Function_v2 -q
```

The function writes structured JSON logs to stdout. Error logs include the exception type and stack frames but omit
exception messages, which can contain sensitive data.

App checks, from this directory:

```bash
npm run lint
npm run lint:aura
npm run format:check
npm run type-check
npm run test:coverage
npx playwright install chromium
npm run test:e2e
npm run build
```

The Playwright smoke test uses a mocked Fusion host and configuration; it does not connect to CDF.

## Module Structure

```
operations_summarizer/
├── module.toml
├── default.config.yaml
├── auth/apps.operations-summarizer.Group.yaml
├── data_modeling/          # spaces, container, view, data model, config node
├── functions/
│   ├── operations_summarizer.Function.yaml
│   └── Operations_Summarizer_Function_v2/
├── agents/operation_summarizer.Agent.yaml
├── src/                    # Fusion app
├── app.json                # @cognite/cli app registration
├── manifest.json           # app network permissions
├── PRD.md
├── SPEC.md
└── App-Brief.md
```

## Support

- [Cognite Toolkit](https://docs.cognite.com/cdf/deploy/cdf_toolkit/)
- [Cognite Hub](https://hub.cognite.com/)
