# CDF Project Foundation Module

The **Foundation Deployment Pack** (`dp:foundation`) is the recommended starting point for any new Cognite Data Fusion project.

- **Built for new projects** — provides exactly what you need to start fresh
- **Quick to set up** — gets you up and running with minimal friction
- **Bloat-free** — no demo data or clutter to clean up later
- **Intuitive** — easy to understand and navigate from day one
- **Highly extensible** — simple to plug in your own data sources and processing logic
- **Reliable** — everything included works out of the box

This module provides the **project-level foundation** shared by two deployment packs: three persona-based access groups and a project setup wizard, aligned with the project-setup SOP.

## Foundation vs. Demo

| | `dp:foundation` (Foundation) | `dp:quickstart` (Foundation Deployment Pack Demo) |
|---|---|---|
| **Use for** | Real customer projects, no synthetic data | Exploring CDF / showcasing end-to-end ingestion + contextualization |
| **Source systems** | `*_extractor` modules (`cdf_pi_extractor`, `cdf_sap_extractor`, …) | `*_data_dump` modules (`cdf_pi_data_dump`, `cdf_sap_data_dump`, `cdf_sharepoint_data_dump`) |
| **Data model** | Choose CDM / ISA / CFIHOS / industry-neutral — see [Choosing a data model](#choosing-a-data-model) | Always CFIHOS (`cfihos_oil_and_gas_extension`) |
| **Ingestion orchestration** | Each extractor module owns its own extraction pipeline config | `common/cdf_ingestion` (shared workflow driving all the CFIHOS transformations) |

Both packs include this module (`cdf_project_foundation`) for the persona access groups and the setup wizard. The wizard **auto-detects which pack you're running** from the sourcesystem modules you selected in Step 2 — you don't need to tell it which pack you're on. See [Which pack am I on?](#which-pack-am-i-on) below for how detection works.

---

## Deploying the Foundation Deployment Pack (or the Demo)

### Step 0 — Prerequisites

> 📖 Before starting, read the project-setup SOP — it is required reading before any deployment step.

Ensure the following are in place:

- **Cognite Toolkit latest >= 0.9.0** (`cdf data upload` and the `CogniteFileContent` manifests need 0.9) installed. Follow the [setup instructions](https://docs.cognite.com/cdf/deploy/cdf_toolkit/guides/setup).
- A `cdf.toml` exists in your project root. If missing, run `cdf init` and choose **Create toml file (required)**.
- Authentication configured and verified:
  ```bash
  cdf auth init
  cdf auth verify
  ```
  See the [Toolkit authentication docs](https://docs.cognite.com/cdf/deploy/cdf_toolkit/guides/auth).

> **Important:** Group source IDs (Entra group object IDs) are stored in `.env` by the setup wizard. Client IDs, client secrets, and other credentials should use interactive or device-code login as per the SOP — never hardcode secrets in config files or `.env`.

---

### Step 1 — Initialise and download modules

From a clean Toolkit project directory, run the interactive module selector:

```bash
cdf modules init
```

Select **Foundation Deployment Pack** for a real customer project, or **Foundation Deployment Pack Demo** to explore CDF with synthetic data.

> **Note:** The Toolkit selector shows display titles (e.g. "Foundation Deployment Pack"). The actual module IDs used in config files and referenced in the tables below are the directory names shown in each table (e.g. `cdf_project_foundation`, `isa_manufacturing_extension`).

> **Module selector controls:** use **Space** to select / deselect a module, **Enter** to confirm.

---

### Step 2 — Select modules

> **Demo pack users can skip this step.** `dp:quickstart` ships a fixed module list
> (`canCherryPick = false` in `packages.toml`) — `cdf modules init` installs everything
> below automatically: `cdf_ingestion`, `cdf_project_foundation`, `cdf_file_annotation`,
> `cdf_entity_matching`, the three `*_data_dump` source modules, and the CFIHOS data
> model + search extension. Go straight to [Step 3](#step-3--run-the-setup-wizard).

The Foundation pack's module selector presents all available modules individually. Make selections carefully:

**Data model** — optional, select **at most one** core variant:

> ⚠️ **Select only one data model variant.** Selecting more than one breaks auto-detection
> and requires the `--variant` flag on every script run. If you select **none**, the
> pack automatically configures itself against the base Cognite Data Model
> (CogniteCore, space `cdf_cdm`) — no extra module required, and the setup wizard
> will not error. Since there's no extension module to create the instance space,
> the setup wizard writes a `data_modeling/cdm_instance_space.Space.yaml` resource
> into `cdf_project_foundation` that creates `sp_{site}_instances` (the same
> `sp_<site>_<suffix>` convention used for the extractor instance spaces). This
> file is only ever written when no extension is selected — it isn't shipped by
> the module itself.

| Option | Description |
|--------|-------------|
| *(none selected)* | Falls back to the base Cognite Data Model (CogniteCore) — `CogniteAsset` / `CogniteTimeSeries` / `CogniteFile` in space `cdf_cdm`. |
| [`isa_manufacturing_extension`](../../datamodels/isa_manufacturing_extension/README.md) | ISA-95 enterprise data model for manufacturing assets (assets, equipment, functional locations, time series). |
| [`cfihos_oil_and_gas_extension`](../../datamodels/cfihos_oil_and_gas_extension/README.md) | CFIHOS enterprise data model for oil & gas assets. |
| [`industry_domain_extension`](../../datamodels/industry_domain_extension/README.md) | Industry-neutral enterprise data model for asset-heavy industries (process, manufacturing, utilities, energy, mining, infrastructure) — a single `Tag` asset hub, work-management views and an `AlarmEvent` record stream. |

**Data model — solution extensions** — optional, select alongside the matching enterprise variant:

| Option | Description |
|--------|-------------|
| [`isa_manufacturing_extension_search`](../../datamodels/isa_manufacturing_extension_search/README.md) | Search-optimised solution views on top of the ISA manufacturing enterprise model. **Only select alongside `isa_manufacturing_extension`.** |
| [`cfihos_oil_and_gas_extension_search`](../../datamodels/cfihos_oil_and_gas_extension_search/README.md) | Search-optimised solution views on top of the CFIHOS enterprise model. **Only select alongside `cfihos_oil_and_gas_extension`.** |
| [`industry_domain_extension_search`](../../datamodels/industry_domain_extension_search/README.md) | Search-optimised solution views on top of the industry-neutral enterprise model. **Only select alongside `industry_domain_extension`.** |

#### Choosing a data model

All four options are production-ready; pick the one whose vocabulary matches the
customer's assets and the industry standard they already work with. The choice is not
locked in forever, but migrating instances between enterprise models after ingestion has
started is real work — decide before Step 3.

| Choose | When | Enterprise model |
|--------|------|------------------|
| **No extension (CDM)** | The customer has no industry-standard vocabulary to honour, or this is a first pilot where the base `CogniteAsset` / `CogniteTimeSeries` / `CogniteFile` types are enough. Nothing stops you adding an extension later. | Cognite Core, space `cdf_cdm` |
| **`isa_manufacturing_extension`** | Discrete and process **manufacturing** customers who model along ISA-95 (enterprise → site → area → work centre), especially where production lines and equipment hierarchies drive the use cases. | ISA-95, space `dm_dom_isa_manufacturing` |
| **`cfihos_oil_and_gas_extension`** | **Oil & gas** customers who already exchange engineering data in CFIHOS — the model follows the CFIHOS tag / equipment / document classes, so handover data maps across with little translation. | CFIHOS, space `dm_dom_oil_and_gas` |
| **`industry_domain_extension`** | Asset-heavy customers in **any other** industry — process, utilities, energy, mining, infrastructure — or a manufacturing/O&G customer who is *not* committed to ISA-95 or CFIHOS. One `Tag` asset hub, work-management views (`WorkOrder` / `Notification` / `WorkOrderOperation`) shaped for InField, and an `AlarmEvent` record stream for high-volume alarms. | Industry-neutral, space `dm_dom_industry` |

Rules of thumb:

- **Follow the standard the customer already uses.** If they hand you CFIHOS deliverables
  or talk in ISA-95 levels, take the matching model — the mapping work you avoid is worth
  more than any feature difference between the models.
- **Otherwise take `industry_domain_extension`.** It is the industry-neutral default and
  the only one of the three extensions that ships work management and an alarm Records stream.
- **Take the matching `*_search` module too** unless you have a reason not to. The search
  solution model is what the Cognite Search UI reads; without it, users browse the
  enterprise model directly.
- **Only the extension changes.** Personas, contextualization, extractors and CI/CD are
  identical across all four — the wizard resolves spaces, dataset and contextualization
  views from whichever one you installed.

What the wizard derives per variant (`site = oslo` shown as an example):

| Variant | Schema space | Instance space | Search space | Dataset |
|---------|--------------|----------------|--------------|---------|
| *(none — CDM)* | `cdf_cdm` | `sp_oslo_instances` | — | — |
| `isa_manufacturing_extension` | `dm_dom_isa_manufacturing` | `inst_oslo_isa_manufacturing` | `dm_sol_isa_manufacturing_search` | `ds_manufacturing_all` |
| `cfihos_oil_and_gas_extension` | `dm_dom_oil_and_gas` | `inst_oslo_cfihos_oil_and_gas` | `dm_sol_oil_and_gas_search` | `ds_oil_and_gas_all` |
| `industry_domain_extension` | `dm_dom_industry` | `inst_oslo_industry_domain` | `dm_sol_industry_search` | `ds_industry_all` |

**Upgrading CFIHOS:** The wizard adds `ds_oil_and_gas_all` and preserves existing dataset entries.
Remove `ds_oil_and_gas_domain_model` from `cdf_project_foundation.dataset` in each `config.<env>.yaml`
once the foundation groups no longer need access to the old dataset.

> **Industry model specifics.** The wizard sets `instance_space` on the module (and on
> `industry_domain_extension_search`, whose location filter reads it) and removes the
> module's own `admin` / `dom_producer` / `ingestion` / `operator` groups — and the search
> module's `sol_consumer` group — because the foundation personas cover every capability
> they carry: `streamsAcl` / `streamRecordsAcl` for the `AlarmEvent` stream,
> `locationFiltersAcl` for the enterprise and search location filters, `dm_sol_industry_search`
> via `{{ additionalSchemaSpaces }}` for the Search UI, and `cdf_cdm_units` instances. No
> `*_SOURCE_ID` env vars are needed for the removed groups. The module ships no sample data
> or diagram images, so the wizard's cleanup has nothing to remove from it.
>
> This is a consolidation, not an equivalence: five groups become three personas, and
> `producer_*` is broader than the `ingestion` and `operator` groups it replaces (project-wide
> RAW and functions write, instance `WRITE_PROPERTIES`). Map the IdP groups behind the removed
> ones by **who** they were for: the human groups (`admin_industry_all_*`,
> `producer_industry_dom_*`) fold into `admin_all_*` / `producer_all_*`, while
> `producer_industry_pp_*` (`ingestion`) and `producer_industry_wf_*` (`operator`) are
> service-principal groups with no human members — transformations, functions and workflows run
> on the Toolkit service principal in test and prod, and an extractor's service principal gets
> its own `producer_ep_<source>_*` group in that source system module. Do not add a service
> principal to `producer_all_*`, and do not keep the module's pipeline groups to work around the
> wider scope — see [Access Groups](#access-groups).

**Source system modules** — select any combination:

| Module | Description |
|--------|-------------|
| [`cdf_pi_extractor`](../../sourcesystem/cdf_pi_extractor/README.md) | Sets up extraction pipeline configs for OSIsoft PI / AVEVA PI time series data. |
| [`cdf_sap_extractor`](../../sourcesystem/cdf_sap_extractor/README.md) | Sets up extraction pipeline configs for SAP assets, equipment, and functional locations via RAW staging. |
| [`cdf_opcua_extractor`](../../sourcesystem/cdf_opcua_extractor/README.md) | Sets up extraction pipeline configs for OPC-UA data via RAW staging. |
| [`cdf_db_extractor`](../../sourcesystem/cdf_db_extractor/README.md) | Sets up extraction pipeline configs for generic database sources (PostgreSQL, etc.) via RAW staging. |
| [`cdf_files_extractor`](../../sourcesystem/cdf_files_extractor/README.md) | Sets up extraction pipeline configs for file sources such as SharePoint. |

**Contextualization modules** — optional:

| Module | Description |
|--------|-------------|
| [`cdf_entity_matching`](../../contextualization/cdf_entity_matching/README.md) | Automated asset–time series matching using rule-based and ML-assisted methods. |
| [`cdf_file_annotation`](../../contextualization/cdf_file_annotation/README.md) | P&ID and document annotation with a Streamlit review app. |

**Common module** — always include:

| Module | Description |
|--------|-------------|
| `cdf_project_foundation` | This module — persona access groups, per-extractor groups, and the interactive setup wizard. Also shipped by `dp:quickstart`, where it covers the same capabilities `cdf_ingestion` used to grant via its own auth files (now removed by the wizard as redundant — see [Access Groups](#access-groups)). |

**Project observability** — recommended:

| Module | Purpose |
|--------|---------|
| [`qualitizer`](../../tools/apps/qualitizer/README.md) | Real-time data quality monitoring and KPI dashboards. Not required for the pack to deploy, but strongly recommended — gives visibility into ingestion health and contextualization coverage from day one. |
| [`context_quality`](../../dashboards/context_quality/README.md) | Contextualization Quality Dashboard **backend**: a daily workflow that measures how well assets, equipment, time series, files and maintenance data are linked, and stores the results as a run log. |
| [`context_quality_dashboard`](../../tools/apps/context_quality_dashboard/README.md) | Contextualization Quality Dashboard **app**: the Fusion app that shows the backend's results. Select it together with `context_quality`. |

> **Contextualization Quality Dashboard — install order.** The two modules deploy differently:
>
> 1. **Before Step 4, move the app out of `modules/`.** Move `context_quality_dashboard` to where you keep your
>    Fusion apps. Its `auth/` group is a placeholder that only exists so that Toolkit accepts the module; do not
>    build or deploy it. Unlike Qualitizer's, the setup wizard does not remove this group, so check that
>    `modules/tools/apps/context_quality_dashboard` is gone before you build or set up CI/CD.
> 2. **Backend first, with the Toolkit.** `context_quality` is deployed with `cdf build` / `cdf deploy` in
>    [Steps 4–5](#step-4--build-and-validate-with-a-dry-run), together with the rest of the pack. Then run it once
>    ([backend Step 5](../../dashboards/context_quality/README.md#step-5-run-it-once-and-check)).
> 3. **App separately, with the apps CLI.** Deploy the app with `npx @cognite/cli apps deploy` — see the app's
>    [Deployment](../../tools/apps/context_quality_dashboard/README.md#deployment) section.
>
> What the Foundation setup does not cover:
>
> - The setup wizard (Step 3) does not configure the dashboard. Set its `metrics*` variables in
>   `config.<env>.yaml` and its `CQ_*` values in `.env` by hand
>   ([backend Steps 2–3](../../dashboards/context_quality/README.md#step-2-set-the-environment-values)).
> - The backend has its own prerequisites, such as the `record_views` alpha flag in `cdf.toml` — see its
>   [Prerequisites](../../dashboards/context_quality/README.md#prerequisites).
> - The backend's group names (`metricsFunctionGroupName`, `metricsDashboardGroupName`) default to `_dev` names; set
>   them per environment.
> - The persona groups let users **open** the app (`context-quality-dashboard`); producers and admins can also
>   deploy it, as for Qualitizer. To **see results**, users must also be members of the backend's dashboard-users
>   group (`metricsDashboardGroupName`, default `consumer_context_quality_dashboard_dev`, bound to the IdP group
>   `CQ_DASHBOARD_GROUP_SOURCE_ID`), which grants read access to the run log.

---

### Step 3 — Run the setup wizard

From the Toolkit project root, run the interactive setup wizard. It prompts for CDF project names, site/location, Entra ID group source IDs, source system owner contacts, and ApplicationOwner (if file annotation is installed), then writes all `config.<env>.yaml` files and `.env` in one pass.

#### Which pack am I on?

The wizard header shows the resolved pack and data model variant on every run:

```
──────────────────────────────────────────────────────────
  Foundation Deployment Pack Demo — Project Setup
──────────────────────────────────────────────────────────
  ✓  Deployment pack    : demo
  ✓  Data model variant : cfihos_oil_and_gas_extension
```

Detection looks at which `modules/sourcesystem/` modules are installed:

| Installed sourcesystem modules | Resolved pack |
|---|---|
| Only `*_extractor` modules (`cdf_pi_extractor`, …) | `foundation` |
| Only `*_data_dump` modules (`cdf_pi_data_dump`, …) | `demo` |
| Both kinds, or neither | **Ambiguous** — the wizard prompts you to choose |

You never need to pass a flag for this — it's fully automatic for both packs shipped via `cdf modules init`. The ambiguous case only comes up if you hand-cherry-picked source system modules from both packs into the same project.

> **Environment selection — first prompt:** Toolkit creates `dev`, `prod`, and `staging` (= test) config files during `cdf modules init`. The wizard detects these and asks:
> *"You selected dev and prod while installing the DP. Continue with current selection (dev, prod)?"*
> Answer **Y** to proceed with the detected environments, or **N** to modify the selection. Config files for deselected environments are removed after you confirm all changes.

```bash
python modules/common/cdf_project_foundation/scripts/setup_project.py
```

The wizard is **idempotent** — re-running it pre-fills every prompt with the current values so you can update individual fields without re-entering everything.

For non-interactive use (e.g. onboarding scripts), skip the confirmation prompt with `-y`:

```bash
python modules/common/cdf_project_foundation/scripts/setup_project.py -y
```

Other options:

```bash
python modules/common/cdf_project_foundation/scripts/setup_project.py -y --variant isa_manufacturing_extension

python modules/common/cdf_project_foundation/scripts/setup_project.py -y --variant industry_domain_extension

python modules/common/cdf_project_foundation/scripts/setup_project.py -y --variant cdm

python modules/common/cdf_project_foundation/scripts/setup_project.py --check   # CI drift check
```

> When more than one data model directory exists under `modules/datamodels/` (as in
> this catalog repo), auto-detection cannot pick one — pass `--variant` explicitly.
> A real deployment pack contains exactly one model directory.

---

### Step 4 — Build and validate with a dry-run

Run a build and dry-run to catch config errors before touching any live CDF project:

```bash
# Toolkit < 0.8.0
cdf build --env dev

# Toolkit >= 0.8.0
cdf build -c config.dev.yaml

cdf deploy --dry-run
```

Repeat for `test` and `prod` as needed. Fix any reported issues and re-run.

---

### Step 5 — Deploy

Once the dry-run is clean, deploy to your project:

```bash
cdf deploy
```

---

### Step 6 — Set up CI/CD (recommended)

CI/CD is recommended for every delivery project so later deploys follow the branch promotion flow instead of running from a laptop. Generate pipelines that run `cdf build` on pull requests and deploy on merge / release, for either GitHub Actions (default) or Azure DevOps. This can also be triggered through the setup wizard (Step 3):

```bash
python modules/common/cdf_project_foundation/scripts/generate_actions.py --force
python modules/common/cdf_project_foundation/scripts/generate_actions.py --force --provider ado
```

> **Access:** generating and pushing the workflows needs only write access (and, on GitHub, a token
> with the `workflow` scope). Creating environments, secrets, and branch protection needs
> **repository admin**. If your repository already has the `Toolkit Deploy …` workflows, CI/CD is
> already set up — skip this step. The generated `docs/FOUNDATION_CICD.md` starts with a
> *Before you start* table showing which steps need which access.

The script reads `org-dir` and toolkit version from `cdf.toml` automatically. It uses `environment.project` from each `config.<env>.yaml` as the CDF project name and validates that `environment.name` matches the expected environment.

**GitHub (default):** writes `.github/workflows/` (`dry-run.yml`, `deploy-dev.yml`, `deploy-prod.yml`, and `deploy-test.yml` when `config.test.yaml` exists) and `docs/FOUNDATION_CICD.md` (GitHub Environments and secrets). Configure `ADMIN_SOURCE_ID`, `CONSUMER_SOURCE_ID`, and `PRODUCER_SOURCE_ID` as GitHub Environment variables alongside the CDF auth variables. PR validation never loads `IDP_CLIENT_SECRET` — it only runs `cdf build`, because `pull_request` compiles the workflow YAML from the PR's own merge ref.

**Azure DevOps (`--provider ado`):** writes `.devops/` (`dry-run-pipeline.yml` and one `deploy-<env>-pipeline.yml` per configured environment) and `docs/FOUNDATION_CICD.md` (variable groups, the per-environment deploy pipeline registrations, and the Build Validation branch policy). See `docs/FOUNDATION_CICD.md` for the exact setup steps. Unlike GitHub's single per-environment Environment, each environment gets two variable groups: a non-secret `<env>-toolkit-config` group used by both `toolkit-pr-validate` and the deploy pipeline, and an `<env>-toolkit-credentials` group used by the deploy pipeline only — PR validation never loads a secret, since Build Validation runs compile the pipeline YAML from the PR's own merge ref and can't be trusted with one.

Branching model: PRs to `dev`; PRs to `main` and deploy **test** on merge to `main` only when `config.test.yaml` exists; deploy **dev** on merge to `dev`, and **prod** on a GitHub Release (or, for Azure DevOps, a `vX.Y.Z` tag) from `main`.

---

## Module Architecture

```
cdf_project_foundation/
├── auth/
│   ├── consumer.Group.yaml        # consumer persona (read-only)
│   ├── producer.Group.yaml        # producer persona (read/write)
│   └── admin.Group.yaml           # admin persona (full + groups:write)
├── scripts/
│   ├── _pack_config.py            # shared path / config helpers (also used by generate_actions.py)
│   ├── _style.py                  # ANSI colours, section headers, ChangeRecord, changes table
│   ├── _prompts.py                # interactive prompts (text, yes/no, choice, .env variable)
│   ├── _env_io.py                 # .env file parse / upsert helpers
│   ├── _yaml_patch.py             # line-preserving YAML scalar patcher
│   ├── setup_project.py           # interactive wizard — creates / updates config.<env>.yaml
│   ├── generate_actions.py        # generates GitHub Actions or Azure DevOps CI/CD (--provider)
│   └── generate_env_configs.py    # generates config.{dev,test,prod}.yaml skeletons
├── templates/
│   ├── github/                    # GitHub Actions workflow templates
│   └── ado/                       # Azure DevOps pipeline templates
├── default.config.yaml
└── module.toml
```

---

## Access Groups

Three CDF groups are deployed, each bound to an Entra ID security group via its `sourceId` (the Entra ID group **Object ID**, recorded per SOP Access control, Step 4c). Naming follows the **SOP**:

```
<persona>_[{site}_]all_<environment>
```

- `persona` (required): `consumer` | `producer` | `admin`
- `site` (optional): e.g. `oslo` — set via the site / location prompt in the wizard
- `type` (required): `all` for broad persona groups; `ep_<source>` for per-extractor groups (e.g. `ep_sap`, `ep_pi`)
- `environment` (required): `dev` (covers **dev + test**) | `prod`

| Group | Name (example) | Persona | Capability scope |
|-------|---------------|---------|-----------------|
| `consumer.Group.yaml` | `consumer_all_dev` / `consumer_oslo_all_prod` | Read-only | READ on data models / instances / timeseries / files / transformations, scoped to `{{ dataset }}` / `{{ instanceSpaces }}` / `{{ schemaSpace }}` — `instanceSpaces` includes the project-level DM space plus one per installed extractor. Also READ on `{{ additionalSchemaSpaces }}` (so the Search UI can resolve the variant's search-solution views) and on `cdf_cdm_units` instances |
| `producer.Group.yaml` | `producer_all_dev` / `producer_oslo_all_prod` | Read/write | Consumer rights plus WRITE to instances / timeseries / files / RAW, run transformations, workflow orchestration, sessions CREATE, plus `functionsAcl` and `entitymatchingAcl` and read access to `{{ additionalSchemaSpaces }}` (base CDM/IDM + the installed variant's search-solution space) |
| `admin.Group.yaml` | `admin_all_dev` / `admin_all_prod` | Admin | Full capabilities including `groups:write`, projects, datasets, data models, transformations, workflows, extraction pipelines |

All three groups also have `appHostingAcl` scoped to the Fusion apps the pack ships, `qualitizer` and
`context-quality-dashboard`: READ and RUN for consumers, READ, WRITE and RUN for producers and admins.

They also carry `streamsAcl` and `streamRecordsAcl` for data models that ship a Records stream (the
industry domain model's alarm stream): records are scoped to `{{ instanceSpaces }}` — READ for
consumers and admins, READ and WRITE for producers — while `streamsAcl` has no space scope, so it is
granted project-wide (READ, plus CREATE and DELETE for admins).

All three also carry `locationFiltersAcl` (READ; READ and WRITE for admins), scoped to **all**.

> **Why `all`, and what it does and does not grant.** `idScope` *is* supported for this ACL — the
> data model modules' own groups use it — so the scope is deliberately wide, not a Toolkit
> limitation. Narrowing it needs a wizard-written variable: the filter external IDs differ per
> variant, CFIHOS does not expose its filter IDs as module variables, and the CDM variant installs
> no location filter at all (an empty `idScope` is not a valid alternative). Until that variable
> exists, every persona can **list and read the definitions** of all location filters in the
> project, including ones belonging to other solutions. It grants no access to the data behind
> them — instances, time series and files stay governed by the space and dataset scopes above.
> Narrowing this is tracked separately; do not widen any other ACL on the same reasoning.

These capabilities — streams, location filters, the search-solution schema space and the
`cdf_cdm_units` instance space — replace the ones in the data model module's own groups, which the
wizard removes as redundant. `tests/test_foundation_setup_wizard.py` asserts that every ACL in a
removed group is granted by at least one persona here.

Map the IdP groups behind those removed groups by **who** they were for, not one-to-one. The human
groups (`admin_industry_all_*`, `producer_industry_dom_*`) fold into `admin_all_*` /
`producer_all_*`. The pipeline groups (`producer_industry_pp_*`, `producer_industry_wf_*`) are
service-principal groups, not human ones: transformations, functions and workflows run on the
Toolkit service principal in test and prod, and an extractor's service principal gets its own
`producer_ep_<source>_*` group in that source system module (SOP Project setup, Step 3c; SOP Data
onboarding, Step 6). Do not add a service principal to `producer_all_*` — it is a human persona.

The wizard stores group source IDs in `.env` as `CONSUMER_SOURCE_ID`, `PRODUCER_SOURCE_ID`, `ADMIN_SOURCE_ID` and the config files reference them via `${…}`. These are Entra ID object IDs, **not secrets**.

For [CFIHOS Search](../../datamodels/cfihos_oil_and_gas_extension_search/README.md#access-group), the wizard
keeps the separate Search consumer group and its source ID. Set `SOL_CONSUMER_GROUP_SOURCE_ID` in `.env`
and in each deployment environment or Azure variable group. The foundation consumer alone cannot read
the Search schema and location filter.

> **Service-principal / per-extractor groups**: This module ships only the three core persona groups. Add a producer group for each extractor service principal in the `auth/` folder of that source system module, as set out in SOP Data onboarding, Step 6.

---

## Project Setup Wizard — Reference

The wizard (`scripts/setup_project.py`) is split across several helper modules:

| Module | Responsibility |
|--------|---------------|
| `_style.py` | ANSI colours, section headers, `_ok` / `_warn` / `_hint`, changes table |
| `_prompts.py` | `prompt`, `prompt_yes_no`, `prompt_choice`, `prompt_env_var` |
| `_env_io.py` | `.env` file parse and upsert helpers |
| `_yaml_patch.py` | Line-preserving YAML scalar patcher (preserves comments and blank lines) |
| `_i18n.py` / `_messages_ja.py` | English-keyed message catalogue (`t()`) and locale resolution — see [Language](#language) |

### Language

The wizard's interactive prompts and messages are available in English (default) and
Japanese. The active locale is resolved once, at startup, in this order:

1. The `CDF_LOCALE` environment variable (`en` or `ja`) — an explicit override for
   when OS detection gets it wrong.
2. On macOS, the System Settings UI language (`defaults read -g AppleLocale`) — this
   reflects the actual UI language regardless of the shell's own locale env vars,
   which commonly stay `en_US.UTF-8` even when macOS itself is set to Japanese.
3. On Windows, the Windows UI language (`GetUserDefaultUILanguage`).
4. On other Unix (Linux, CI, containers) — or if OS detection above didn't resolve —
   the terminal's own locale: `LC_ALL` → `LC_MESSAGES` → `LANG` (first one set wins).

An unsupported or unparseable locale (e.g. `fr_FR.UTF-8`, `C`, `POSIX`) falls back to
English silently — no error, no first-run language prompt. Example:

```bash
CDF_LOCALE=ja python scripts/setup_project.py
```

`setup_project.py --check` (used in CI) always prints in English and exits with the
same codes regardless of locale, since its output is consumed by tooling, not read
interactively.

### Wizard flow

1. Resolves which pack (`foundation` or `demo`) this project is set up for — see [Which pack am I on?](#which-pack-am-i-on). Shown in the header; only prompts if genuinely ambiguous.
2. Prompts for which environments to set up (all three, dev only, dev+prod, or custom).
3. Asks for the CDF project name for each selected environment (pre-filled on re-run).
4. Asks for an required site / location name — used as access-group suffix and source system location.
5. Prompts for source system integration owner, data owner and operational owner contacts (shared or per-module).
   - For the CFIHOS data model: prompts for **data model owner** name and email (renamed from "integration owner" to reflect its purpose).
6. Prompts for group source IDs (Entra ID object IDs) and writes them to `.env`.
7. Asks for the Streamlit ApplicationOwner email if `cdf_file_annotation` is installed.
8. Shows a review summary then confirms before writing anything.
9. Creates new config files or updates existing ones in-place (preserving comments).
10. Removes redundant auth files from contextualization, tools, data model (CFIHOS, industry) and (Demo pack) `cdf_ingestion` modules covered by the foundation personas.
    - Deletes the data model module's development-only files without asking — the diagram images in the module root (nested images are left), plus the CFIHOS model-generator toolkit (`cfihos_model_config/`). No data model ships sample data, so nothing ingestible is removed. Skipped only on the CFIHOS Demo pack (`dp:quickstart`), which is meant to be explored; ISA and the industry model are always resolved as Foundation (see [Which pack am I on?](#which-pack-am-i-on)), so an `dp:industry_quickstart` or ISA-plus-dump project *is* cleaned. Note the module READMEs embed those diagrams, so they render with broken images afterwards, and `cfihos_model_config/` is a `uv` workspace member — delete it in a clone of this repo and `uv sync` fails until you restore it.
    - Warns, without deleting, if the data model module still holds sample-data directories (`raw/`, `transformations/`, `workflows/`, `upload_data/`, `files/`) from a scaffold created before that content moved into the `*_data_dump` modules.
    - Lists any installed `sourcesystem/*_data_dump` modules. These hold the sample data, and installing one is a deliberate choice, so the cleanup above never removes it — remove the module's directory to keep its data out of the deployment. Two *other* steps do edit dump modules, each reported in the same summary: step 11 below, and the `upload_data` manifest rewrite that keeps the sample data's instance space in sync with the project's.
11. Removes the synthetic diagram-annotation pipeline if both `cdf_sharepoint_data_dump` and `cdf_file_annotation` are installed — see [Demo pack: synthetic diagram-annotation cleanup](#demo-pack-synthetic-diagram-annotation-cleanup).
12. Offers to generate GitHub Actions or Azure DevOps CI/CD workflows (recommended — this includes a `setup_project.py --check` step before every `cdf build`, so a project with stale config fails with an actionable message instead of a raw Toolkit build error).

| Env key | Maps to | Config file |
|---------|---------|------------|
| `dev` | Development | `config.dev.yaml` |
| `test` | Test / Staging | `config.test.yaml` |
| `prod` | Production | `config.prod.yaml` |

---

## Configuration

```yaml
# default.config.yaml — key variables (populated by the wizard)
site: ""                                   # optional site segment for group names
dataset: []                                # auto-populated from installed source system modules
schemaSpace: "dm_dom_isa_manufacturing"    # ISA default; CFIHOS uses dm_dom_oil_and_gas,
                                           # industry_domain_extension uses dm_dom_industry
# instanceSpace is site-derived once a site is entered: inst_{site}_isa_manufacturing
# (CFIHOS: inst_{site}_cfihos_oil_and_gas, industry: inst_{site}_industry_domain). Falls back
# to the domain-only default (shown here) before a site has been set, same convention as the
# CDM sp_{site}_instances fallback.
instanceSpace: "inst_isa_manufacturing"    # ISA default; CFIHOS uses inst_cfihos_oil_and_gas,
                                           # industry_domain_extension uses inst_industry_domain
instanceSpaces: ["inst_isa_manufacturing"] # project-level space + per-extractor spaces (computed by wizard)
dataModelVariant: isa_manufacturing_extension

# Read-only producer.Group.yaml scope, in addition to schemaSpace. Base CDM/IDM spaces
# are always included; the installed variant's own search-solution space is appended
# (cfihos_oil_and_gas_extension -> dm_sol_oil_and_gas_search,
#  isa_manufacturing_extension -> dm_sol_isa_manufacturing_search,
#  industry_domain_extension -> dm_sol_industry_search, cdm -> none extra).
# Computed per env by setup_project.py; static default here is CDM-only.
additionalSchemaSpaces: ["cdf_cdm", "cdf_idm", "cdf_cdm_units"]

# Computed per env by setup_project.py:
consumerGroupName: "consumer_all_dev"
producerGroupName: "producer_all_dev"
adminGroupName: "admin_all_dev"

# Entra ID group object IDs — stored in .env, referenced here via ${…}:
consumerSourceId: "${CONSUMER_SOURCE_ID}"
producerSourceId: "${PRODUCER_SOURCE_ID}"
adminSourceId: "${ADMIN_SOURCE_ID}"
```

---

## Dependencies

**Package**: `dp:foundation` (primary), also shipped by `dp:quickstart` (Demo).

Self-contained. The group ACLs reference `{{ dataset }}`, `{{ instanceSpaces }}`, `{{ schemaSpace }}`, and `{{ additionalSchemaSpaces }}`, which must match the values used by the deployed source-system and data-model modules. `instanceSpaces` is computed by the setup wizard as the project-level DM space plus one per installed extractor module.

On `dp:quickstart`, this module's persona groups replace `common/cdf_ingestion`'s own auth files (removed by the wizard as redundant) — `cdf_ingestion` itself (workflows, datasets) stays installed and required.

See the project-setup SOP for the authoritative procedure covering environments, Entra ID integration, CI/CD, and sign-off.

---

## Running the Tests

The test suite lives in `tests/test_foundation_setup_wizard.py` at the repo root and covers `_yaml_patch`, `_env_io`, and the core logic of `setup_project.py`.

**Prerequisites** — a Python environment with `pytest` and `pyyaml`:

```bash
pip install pytest pyyaml
```

**Run all foundation wizard tests:**

```bash
# From the library repo root
pytest tests/test_foundation_setup_wizard.py -v
```

**Run alongside the CI/CD generator tests:**

```bash
pytest tests/ -v
```

**Run a specific class or test:**

```bash
pytest tests/test_foundation_setup_wizard.py::TestYamlPatchSetValue -v
pytest tests/test_foundation_setup_wizard.py::TestMigrateStagingToTest::test_renames_and_patches_file -v
```

> The tests use `tmp_path` fixtures for all file I/O — no project files are modified.
