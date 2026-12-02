# Work Order Classifier

An AI-assisted Cognite Fusion (Flows) app that classifies work orders into ISO 14224-style failure modes with a Cognite AI agent, plus the Toolkit resources it needs.

## Overview

Without this app, reliability engineers read thousands of unstructured work order descriptions and tag failure modes by hand, which is slow and inconsistent. The Work Order Classifier runs a supervised loop: fetch a work order, classify it with the agent, review the suggested failure mode and reasoning, then optionally write the result back to CDF. A human confirms every write-back.

> **Deploy the Toolkit resources first.** The app has no in-code defaults. It reads its startup configuration from one CDF config node (`inst_woc_app_config` / `woc_config`) and looks up one AI agent, both created by this module. Without them the app shows a setup screen instead of the classifier. See [Deployment](#deployment).

### Features

- **Three inputs** – Enter text and an asset class, look a work order up by ID, or fetch a batch of recent work orders (optionally filtered by asset class)
- **AI classification** – One request to the helper agent returns a failure mode external id and reasoning. There is no confidence score.
- **Write-back** – Save the chosen failure mode to a configurable property on the work order instance, after a confirmation dialog
- **Evaluation set** – Add classified work orders to a YAML eval set stored in CDF Files, and download it for agent testing
- **Configurable taxonomy** – Edit asset classes, failure modes, the data model, and the work order view settings in the Configuration page. Save to CDF Files to share the settings across users.
- **Dark and light mode**

### How to use

1. **Classifier → Enter text** – Paste a work order description, pick an asset class, and click **Classify** (or press Ctrl/Cmd+Enter). Choosing "Unknown" sends every failure mode to the agent, which can reduce accuracy.
2. **Classifier → Lookup by ID** – Enter an ID and click **Fetch**. The app searches the configured lookup fields. Then click **Classify**.
3. **Classifier → Recent** – Set **Number to show** (1 up to the page limit, default 1000), optionally choose asset classes, click **Fetch Recent**, then click **Classify** on a row.
4. **Review** – The results card shows the failure mode name, the agent's reasoning, and how many failure modes were considered.
5. **Write back and eval set** – For a work order fetched from CDF, click **Save classification to CDF** (needs a write-back field) or **Add to eval set**. **Download eval set YAML** saves the whole set.
6. **Configuration** – Use the sidebar sections General, Work orders, Asset classes, Failure modes, and AI Agent.

Product goals and non-goals are in [PRD.md](PRD.md). User-visible behavior is specified in [SPEC.md](SPEC.md); update it when the workflow, CDF reads and writes, or agent behavior changes.

Before certifying or handing over the app, fill in [App-Brief.md](App-Brief.md) with your own details (customer, tier, owner, maintainer, support path, users, business value, milestones, user role, problem, and success criteria). Changing the maintainer alias after certification triggers re-certification.

## Module Components

### Toolkit resources

| Resource | Identifier | Purpose |
| --- | --- | --- |
| Schema space | `dm_sol_woc_app` | Holds the config data model and view |
| Config instance space | `inst_woc_app_config` | Holds the config node. Keep it out of scoped write grants. |
| Data model | `WOCConfig_SOL` | Version comes from `woc_config_version` |
| Container and view | `WOCConfig` | Shape of the config node |
| Config node | space `inst_woc_app_config`, external id `woc_config` | Agent defaults, sample taxonomy, sample work orders, fetch, API, and cache limits |
| AI agent | `{cdf_project}_{woc_agent_external_id_suffix}` | Classifies work orders |

These names are literals in the YAML and in `src/app-config/config-location.ts`. Renaming them without a matching app release stops the app from finding the node. `src/app-config/toolkit-drift.test.ts` checks that they stay aligned.

The app lists data models in `dm_sol_woc_app` with `allVersions=false` and uses the `WOCConfig` view version on the latest `WOCConfig_SOL`. A view version bump does not require an app rebuild. Bump `woc_config_version` only when a top-level property is added or changed, and bump the view and data model together.

`schemaVersion` on the node is the content shape (currently `1`). Renaming or removing a key inside a section requires a `schemaVersion` bump and a matching app release. The view version does not protect against that.

### Flows app

A React 19 / TypeScript / Vite app built on `@cognite/app-sdk`, `@cognite/sdk`, and `@cognite/aura`. All CDF access runs in the browser with the signed-in user's session. There is no custom backend.

## Deployment

### Release flow

Run the Toolkit build and deploy commands from the **root of the repo**. Run every Cognite CLI app command (`apps deploy`, `apps sign`, `apps publish`, `apps activate`, `apps skills pull`, `apps status`, `apps submit`) from **this module folder**:

`modules/tools/apps/work_order_classifier`

Those commands read `app.json` in the current directory. Running them from the library repo root fails because `app.json` is not there.

```mermaid
flowchart LR
  A["Add the module to the Toolkit repo"] --> B["Deploy the Toolkit module"]
  B --> C["Deploy the app"]
  C --> D["Sign, certify, and activate"]
  D --> E["Merge to the main branch"]
```

1. Add `work_order_classifier` to the Toolkit project (see [Adding the module to a Toolkit project](#adding-the-module-to-a-toolkit-project)).
2. From the root of the repo, build the module, dry-run the plan, then deploy (see [Build and deploy](#build-and-deploy)).
3. Deploy the app from this module folder.
4. Sign the bundle, certify it for production, publish, and activate (see [Sign, certify, and activate](#7-sign-certify-and-activate)).
5. Merge the module changes to the main branch of the repo that ships this app.

### Prerequisites

- Cognite Toolkit **0.9.x** or later
- `agents = true` under `[alpha_flags]` in the project's `cdf.toml` (the module deploys an AI agent)
- Node **22.12+** and npm, for the app
- Access to the npm registry that hosts `@cognite/aura` and `@cognite/app-sdk`
- A CDF project with AI agents enabled, and work order instances (for example `CogniteActivity`) in a queryable data modeling space

### Adding the module to a Toolkit project

1. Add the module to your Toolkit project (for example with `cdf modules add` and select the **Work Order Classifier** pack, `dp:work_order_classifier`). The defaults from `default.config.yaml` are merged into your `config.<env>.yaml` under `modules.<path>.work_order_classifier`.
2. Set `cdf_project` to your CDF project name. The agent external id uses it.
3. Review the other variables (see [Variables](#variables)).
4. [Build and deploy](#build-and-deploy) the Toolkit resources.
5. From `modules/tools/apps/work_order_classifier`, deploy the app, then sign, certify, and activate it (see [Deploy the app](#6-deploy-the-app) and [Sign, certify, and activate](#7-sign-certify-and-activate)).

### Build and deploy

From the root of the repo:

```bash
cdf build -c config.<env>.yaml -m work_order_classifier
cdf deploy --dry-run --verbose
cdf deploy
```

`cdf build` builds only this module. `cdf deploy --dry-run --verbose` prints the deploy plan so you can check it before anything is written. `cdf deploy` writes the built resources to CDF.

`cdf deploy` overwrites the config node and the agent, including edits made in Fusion. This module is the source of truth. Change values here and redeploy. Two installs of this app in one project are not supported.

### Variables

`cdf build` substitutes variables from your `config.<env>.yaml`. It does **not** read `default.config.yaml`; that file lists the defaults that `cdf modules add` copies into your config. If you add the module by hand, copy the values yourself. If **every** `woc_*` variable is unresolved, your `config.<env>.yaml` does not contain them.

- `cdf_project` – CDF project name, used in the agent external id
- `woc_config_version` – view and data model version
- `woc_agent_model`, `woc_agent_runtime_version`, `woc_agent_external_id_suffix`, `woc_agent_name`, `woc_agent_description` – also used by `agents/agent_work_order_classifier.Agent.yaml`
- `woc_limits_*` – lookup, page, message, and cache limits. These must be numbers: the node writes them unquoted, and the app rejects a non-numeric value with a message that names the key. Only `woc_limits_lookup` and `woc_limits_page` change behavior today. The message, agent-cache, and `woc_limits_cache_*` values are required and validated but not read yet.

`woc_agent_model` is `cognite/fast`. `sampleConfig`, `sampleWorkOrders`, and the agent `instructions` are literal JSON or text on the node. Edit `data_modeling/woc_config.Node.yaml` to change them, and keep the instructions identical in `agents/agent_work_order_classifier.Agent.yaml`.

### Access

This module does not deploy groups. CDF has no deny. "Restricted" means `inst_woc_app_config` is kept out of scoped write grants.

- **App users:** `dataModels:read` covering `dm_sol_woc_app` and `dataModelInstances:read` covering `inst_woc_app_config`. An unscoped read already covers both. Add these spaces only to groups whose read is limited to a list of spaces. Users also need read access to the deployed agent.
- **Config editors:** `dataModelInstances:write` covering `inst_woc_app_config`. Anyone with unscoped `dataModelInstances:write` can still change the node. Scope write grants if that is not acceptable.
- **Deploy principal:** `dataModels:write` and `dataModelInstances:write` on these spaces, plus agent write (normal Toolkit deploy rights).

The config node is readable by every app user. Do not put secrets in it. Agent instructions are visible to app users.

What the app calls, taken from `src/services` and `src/app-config`:

| Call | Used for | Access needed |
| --- | --- | --- |
| `GET models/datamodels` and `POST models/instances/byids` | Load the config node at startup | Read on `dm_sol_woc_app` and `inst_woc_app_config` |
| `instances.query` | Look up and fetch recent work orders | Read on the work order model and instance space |
| `instances.upsert` | Write the classification back | Write on the work order instance space (only when a write-back field is set) |
| `files.retrieve`, `getDownloadUrls`, `upload` | Shared user config and the eval set | Files read and write |
| `/ai/agents` (list, `byids`, upsert) | Look up the agent, update its model and runtime | Agents read, and write for update |
| `/ai/services/availability` | List the models and runtime versions offered by **Update model and runtime** | Read |
| `/ai/agents/chat` | Classify a work order (single request and response, no streaming) | Agents run |

### Setting up a new CDF project

#### 1. Get the app code

1. Open a terminal in this module folder and run `npm install` (Node 22.12+).
2. Optional: copy `env.example` to `.env` for CLI deployment values. To change the dev server port, run `npm start -- --port <number>`.
3. Make sure the Toolkit resources are deployed, then run `npm start`. The app opens in the browser, or in Fusion when run in the Flows host.

#### 2. Point the CLI at your project (`app.json`)

`deployments[0]` is for the Cognite CLI only. The running app does not read it. The shipped values are placeholders (`ORG`, `PROJECT`, `BASE_URL`, `CLIENT_ID`, `SECRET_NAME`). Replace each one by hand before deploying. The CLI does not fill them in from `.env`.

| Field | Purpose |
| --- | --- |
| `org` | Fusion organization slug stored for the CLI deployment record |
| `project` | CDF project name you deploy the app to |
| `baseUrl` | CDF API base URL for that cluster |
| `deployClientId` | Service principal client ID for non-interactive deploy |
| `deploySecretName` | Name of the secret holding the client secret in your CI environment |

`externalId`, `name`, `description`, and `versionTag` identify the app in Fusion. Use a distinct `externalId` if you deploy more than one instance.

#### 3. AI agent

The Toolkit module deploys the agent `{cdf_project}_{woc_agent_external_id_suffix}` (shipped suffix: `work_order_classifier_helper_agent`). At startup the app only looks it up. If it is missing, the app shows a setup error (`ensureDefaultAgent` in `src/services/agentsService.ts`). It does not create the agent.

In **Configuration → Agent** the startup banner shows **Agent already exists in CDF** or **Setup failed** with a **Retry setup** button. The same page shows the live agent (name, external id, model, runtime, instructions) and one action: **Update model and runtime** changes the deployed agent in place and keeps its other fields. A later `cdf deploy` overwrites that change. The app has no way to create or delete the agent. Do not edit the instructions in Fusion: the app expects the agent to return JSON only, with `failure_mode_external_id` and `reasoning`.

#### 4. Data model and work order configuration

Open **Configuration → General** and **Work Orders** and set:

| Field | Value for your project |
| --- | --- |
| Model space, version | Space and version of the view that holds work orders (default `cdf_cdm` / `v1`) |
| Work order instance space | Space where work order instances live. Empty in the sample; **Lookup by ID** and **Recent** need it |
| Work order view | View external id, for example `CogniteActivity` |
| Text fields | Fields combined into the classification input, for example `name, description` |
| Path to asset class | Comma- or dot-separated path, for example `assets, assetClass, name` |
| Related views | One view per intermediate path segment, as `space:externalId/version`, for example `cdf_cdm:CogniteAsset/v1, cdf_cdm:CogniteAssetClass/v1` |
| Lookup fields | Fields searched by **Lookup by ID**, for example `externalId` |
| Classification write-back field | Property that receives the failure mode external id. Leave empty for read-only. |

Recent work orders are queried newest first. When you filter by asset class through a multi-segment path over array relations (such as `CogniteActivity.assets`), the app resolves the related views and filters client-side over at most 20 pages, because DMS `nested` filters do not support array relations. Without related views, that filter is skipped. Then define **Asset Classes** and **Failure Modes**. The agent matches on the failure mode description, so specific descriptions improve accuracy. Scope each failure mode to asset classes with `relevant_asset_classes`, or leave it empty to apply to all.

#### 5. Share the configuration

User settings are saved to `localStorage` while you edit. In **Configuration → General**, **Save to Cognite** uploads them to CDF Files with external id `work_order_config_<project>` (project lowercased, hyphens and spaces replaced by underscores). Other users load it at startup (when they have no local settings yet), or with **Load from Cognite**. If the shared file cannot be read, the app keeps empty defaults and shows a notice instead of applying the sample. **Import file** and **Export config** read and write `work_order_config.json`. **Reset to defaults** reloads the shared file, or the sample config from the node when none exists.

The eval set is a YAML file in CDF Files with external id `<project>_work_order_classifier_eval_set` (project lowercased, hyphens and spaces replaced by underscores; runs of hyphens or spaces collapse into one underscore, so eval sets saved under an older name for project IDs containing `--` are not found). Eval-set test names are `work_order_<externalId>`, or `work_order_<space>_<externalId>` when the work order has an instance space, so entries saved without a space prefix before this change are not matched by the "already in eval set" check.

##### Configuration fields

| Field | Type | Description |
| --- | --- | --- |
| `asset_classes` | array | `name`, optional `description`, optional `externalId` |
| `failure_modes` | array | `name`, `description`, `relevant_asset_classes`, `externalId` |
| `model_space`, `model_version` | string | Space and version of the work order view |
| `work_order_view_external_id`, `work_order_instance_space` | string | View and space for work order instances |
| `work_order_text_fields` | string[] | Fields combined into the classification text |
| `work_order_classification_field` | string | Write-back property. Empty disables write-back. |
| `work_order_lookup_fields` | string[] | Fields searched by **Lookup by ID** |
| `path_to_asset_class_work_orders` | string | Path to the asset class property |
| `path_to_asset_class_related_views` | array | One view per intermediate segment. Length is the number of path segments minus one. |
| `last_updated` | string | ISO timestamp of the last update |

#### 6. Deploy the app

From this module folder, run `npm run deploy` for an interactive deploy. Useful flags: `-d 0` (first deployment target), `-d <project-name>`, and `--skip-build`. For a non-interactive deploy, set `deployClientId` and `deploySecretName` in `app.json`, provide the secret in the environment under that name, and run `npx @cognite/cli@latest apps deploy` (there is no `deploy:ci` script).

The committed `.npmrc` sets `legacy-peer-deps=true`, which `npm install` needs for this dependency set. If your registry requires authentication, add the token to your user-level `~/.npmrc` or pass `NODE_AUTH_TOKEN` in automated environments. Never commit a token.

#### 7. Sign, certify, and activate

Deploying the Toolkit module and uploading the app leaves the version as a draft. Publishing to a CDF project needs a developer signature. A production project also needs Cognite's application certification signature. Follow [Signing Flows custom apps from the CLI](https://docs.cognite.com/cdf/flows/guides/code-signing) and [Certifying a Flows custom app for production](https://docs.cognite.com/cdf/flows/guides/application-certification). Run every command from this module folder. You need a registered signing key (`npx @cognite/cli@latest keys generate --interactive`) and [builder certification](https://docs.cognite.com/cdf/flows/guides/builder-certification). Projects with [Dev status](https://docs.cognite.com/cdf/flows/guides/dev-status) need only the developer signature.

1. **Pull builder skills** – `npx @cognite/cli@latest apps skills pull`, then run `/flows-app-brief`, `/flows-code-review` (re-run until `Must Fix open: 0`), `/flows-design-review` (target average 3.8 or higher), and `/flows-external-app-submit` in order. Commit `App-Brief.md` and the latest review reports first; `apps submit` fails on a dirty working tree.
2. **Sign** – `npx @cognite/cli@latest apps sign`, then `npx @cognite/cli@latest apps status .`. Do not commit `.cognite-bundles/`.
3. **Certify (production only)** – `npx @cognite/cli@latest apps submit`. When Cognite approves, save the returned `.cert.sig` next to the developer signature. Do not commit it. Any later code change needs a new version and a new certification.
4. **Publish and activate** – `npx @cognite/cli@latest apps publish .`, `apps activate`, then `apps status .`. The status should show **PUBLISHED** and each signature as **VALID**. If the bundle changes after signing, deploy, sign, and publish again.

#### 8. Quick verification checklist

- [ ] Toolkit resources are deployed, the agent exists, and app users can read `dm_sol_woc_app` and `inst_woc_app_config`
- [ ] **Configuration → Agent** shows the agent and no **Setup failed** banner
- [ ] **Enter text** classifies a sample description and shows a failure mode and reasoning
- [ ] **Lookup by ID** fetches a real work order, and **Recent** lists rows
- [ ] Write-back (if configured) updates the property on the instance in data modeling
- [ ] **Save to Cognite** creates the shared config file, and another user loads it
- [ ] `apps status` shows **PUBLISHED**, valid signatures, and an activated version

## Module Structure

```
work_order_classifier/
├── module.toml                 # Toolkit module definition
├── default.config.yaml         # Default Toolkit variables
├── agents/                     # AI agent
├── data_modeling/              # Spaces, WOCConfig container/view/data model, config node
├── app.json                    # App identity and CLI deployment target
├── manifest.json               # Host CSP network permissions
├── env.example                 # Template for local environment values
├── index.html                  # Vite entry page
├── vite.config.ts              # Vite and Fusion dev-server plugins, chunking
├── vitest.config.ts            # Test config and 80% coverage thresholds
├── vitest.setup.ts             # Test setup (loads the shipped config fixture)
├── tsconfig.json               # TypeScript config (tsconfig.node.json for tooling)
├── biome.json                  # Biome lint and format rules
├── eslint.config.mjs           # ESLint, Aura design-system rules only
├── .npmrc                      # legacy-peer-deps for npm install
├── public/                     # Static assets
├── PRD.md                      # Product goals, non-goals
├── SPEC.md                     # User-visible behavior (source of truth)
├── App-Brief.md                # Certification brief
├── src/
│   ├── app-config/             # Loads the CDF config node at startup
│   ├── components/             # Layout, UI primitives, results and work order components
│   ├── contexts/               # Config, navigation, services, agent bootstrap
│   ├── hooks/                  # React adapters over the view models
│   ├── lib/                    # Pure classifier logic (filtering, message building, JSON extraction)
│   ├── pages/                  # Classifier and Configuration pages
│   ├── services/               # CDF services: classifier, agents, config, eval set
│   ├── testing/                # Shared test fixtures
│   ├── types/
│   ├── utils/                  # CDF request helpers, formatting
│   └── viewmodels/             # State and logic behind the hooks
├── scripts/                    # Build script, ESLint TypeScript preload
└── package.json
```

### Key technologies

- **React 19**, **TypeScript**, **Vite**, **Tailwind CSS v4**
- **TanStack React Query** (data fetching) and **TanStack Virtual** (large result tables)
- **@cognite/sdk** (CDF client), **@cognite/app-sdk** (Flows hosting and Fusion auth), **@cognite/aura** (design system). Aura's stylesheet imports Inter, Space Grotesk, and Source Code Pro from Google Fonts, so `manifest.json` keeps those network permissions.
- **Vitest** (tests, 80% coverage thresholds), **Biome** (lint, format, import order), **ESLint** (Aura design-system rules only). ESLint runs through `scripts/eslint-ts6-preload.cjs` because `typescript-eslint` does not support TypeScript 7 yet.

### Scripts

| Command | Description |
| --- | --- |
| `npm start` | Start the dev server (HTTPS) |
| `npm run build` | Type check, then production build |
| `npm run preview` | Serve the production build locally |
| `npm test` / `npm run test:watch` | Run tests / watch mode |
| `npm run test:coverage` | Run tests with the 80% coverage thresholds |
| `npm run lint` / `npm run lint:fix` | Lint with Biome / fix lint issues |
| `npm run lint:aura` | Check Aura design-system rules with ESLint |
| `npm run format` / `npm run format:check` | Format with Biome / check formatting |
| `npm run type-check` | TypeScript check only |
| `npm run deploy` | Build and deploy |

### Development conventions

- Business logic lives in `viewmodels/` and `services/`. Hooks adapt them to React and components render.
- Inject dependencies through the service container (`ServiceContext`) rather than hard-coding them.
- Write tests first. Every module with logic gets a `*.test.ts(x)` file in the same change.
- Never use `any` or `as unknown as T`.

## Support

### Known limitations

- **Sample taxonomy.** The sample config on the node has 20 generic failure modes, based on ISO 14224 failure mode codes and described in this app's own words, that cover all 16 sample asset classes. It is a starting template pending review by a subject-matter expert. Review and adapt the asset classes and failure modes to your equipment before production use.
- **Agent id.** The agent id is always `{project}_{suffix}`. Only the suffix is configurable (`woc_agent_external_id_suffix`). The app cannot use an existing agent with another id.
- **Config storage.** User settings live in CDF Files and `localStorage`, not on the config node.
- **Related result set size.** The asset and asset class sets chained to the work order query share the page limit (`woc_limits_page`). If a relation returns more nodes than that limit, the affected work orders show an unresolved asset class instead of a resolved one. Raise `woc_limits_page` if you see this.
- **Theming.** Aura tokens are compiled into CSS at build time. Per-customer colors need a rebuild. The header color and logo are set per project in the shared config.

### Troubleshooting

| Symptom | Check |
| --- | --- |
| Setup screen on start | The config node is missing or invalid. Deploy this module's Toolkit resources and check the listed problems. |
| **Setup failed** on the agent banner | The agent is not deployed, or the user cannot read it. Deploy the module, then use **Retry setup**. |
| **Unable to classify** | The agent exists and returns valid JSON. Check that its instructions were not edited. |
| **Classify** is unavailable on **Enter text** | The text is empty, or no failure modes apply to the chosen asset class. Add them in **Configuration → Failure Modes**. |
| No work orders in Lookup or Recent | Instance space, view external id, and data modeling read access |
| Write-back fails | The field exists on the view, is writable, and accepts a string |
| Config not shared between users | Files write access, and the file `work_order_config_<project>` exists in CDF |
| SSL on first run | Accept the certificate prompt for local HTTPS |
| Port in use | Run `npm start -- --port 3002` (or another port) |
| Build fails | Run `npm run type-check` and fix TypeScript errors. If needed, delete `node_modules` and `package-lock.json` and run `npm install` again. |

### Resources

- [Cognite Data Fusion docs](https://docs.cognite.com)
- [Cognite SDK (TypeScript)](https://docs.cognite.com/sdks/typescript/)
- [Cognite App SDK](https://www.npmjs.com/package/@cognite/app-sdk)
- [Cognite Toolkit](https://docs.cognite.com/cdf/deploy/cdf_toolkit/)
- [Signing Flows custom apps from the CLI](https://docs.cognite.com/cdf/flows/guides/code-signing)
- [Certifying a Flows custom app for production](https://docs.cognite.com/cdf/flows/guides/application-certification)
