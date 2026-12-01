# Asset RCA (Flows app)

A Cognite Flows app for root cause analysis: select an asset, gather evidence (files and time series), run AI-assisted analysis, and export a report. v1 targets **Cognite Core Data Model** (`cdf_cdm`) views and deploys CDF agents via the **Cognite Toolkit**.

**New CDF project?** See [SETUP-INSTRUCTIONS.md](./SETUP-INSTRUCTIONS.md). Product scope and acceptance criteria: [PRD.md](./PRD.md).

## Quick start (local development)

**Prerequisites:** Node.js 20+, npm 11+, access to a CDF project, app running inside Fusion (or local HTTPS via Vite). **CDF agents** (`rca-data-retrieval`, `rca-analysis`) must be deployed to the project — the app checks this on load and blocks the workflow if they are missing (see [Deploying](#deploying)).

```bash
npm install
npm start
```

Open the app from Fusion when the dev server is ready. See [Flows: running locally](https://docs.cognite.com/cdf/flows/guides/running-locally) if you hit certificate or host-connection issues.

**Quality checks:**

```bash
npm test
npm run lint
npm run build
```

---



## Adding an evidence type

Use this when Data Retrieval should gather a **new bucket** of CDF instances (e.g. another view’s nodes alongside files, time series, notifications, or work orders).

**Canonical guide:** `specs/004-data-retrieval/spec.md` [→ Registry](specs/004-data-retrieval/spec.md#registry)

**Summary:**

1. Add a row to `DATA_RETRIEVAL_REF_RESOURCE_DEFS` in `[src/services/dataRetrievalTypes.ts](src/services/dataRetrievalTypes.ts)` and matching fields on `ParsedEvidenceRefs` / `EnrichedEvidenceRefs` (TypeScript enforces sync).
2. Add the CDF view in `[src/services/cdfViews.ts](src/services/cdfViews.ts)` and register canvas/preview config when needed.
3. If the type uses a **new** Cognite view family, set `instanceKind` on the view and add it to `INSTANCE_RETRIEVAL_VIEWS` in `[src/services/cdfViews.ts](src/services/cdfViews.ts)`.
4. Update `[toolkit/modules/rca_troubleshooting/agents/rca-data-retrieval.Agent.yaml](toolkit/modules/rca_troubleshooting/agents/rca-data-retrieval.Agent.yaml)` so the agent fills the new JSON bucket, then redeploy agents.
5. Add tests (`dataRetrievalTypes.test.ts`, and `enrichEvidence.test.ts` / `evidenceRetrievalAgent.test.ts` when behavior is non-trivial).

Parsing, enrichment, tabs, and agent prompt bucket lists are **registry-driven** — no hardcoded lists to extend in `enrichEvidence` or the Data Retrieval UI.

**Related assets only** (no new registry tab): see [Related assets (non-registry)](specs/004-data-retrieval/spec.md#related-assets-non-registry) in the same spec.

**LIMS** (sample points + results, deferred): not registry-driven; when added, `limsResults` must be tagged with `sourceSamplePoint` after enrichment — see [LIMS (non-registry, deferred)](specs/004-data-retrieval/spec.md#lims-non-registry-deferred).

Update `[specs/004-data-retrieval/spec.md](specs/004-data-retrieval/spec.md)` if user-visible behavior or CDF touchpoints change (see `[AGENTS.md](AGENTS.md)` §0).

---



## Adding an intake starting-point type

Use this when **investigation intake** should accept a new selectable starting object alongside assets and notifications (e.g. impact incidents).

**Canonical guide:** `[specs/002-asset-intake/spec.md](specs/002-asset-intake/spec.md)`

**Summary:**

1. Add or retarget the CDF view in `[src/services/cdfViews.ts](src/services/cdfViews.ts)` and define `intakeSelection` on that view (`kind`, `badgeVariant`, `clearLabel`, `searchSectionLabel`, `displayLabelProperties`, optional `formatDetail` / `formatSubDetail`). Include the view in the intake selection registry (`INTAKE_SELECTION_KINDS` is derived from views with `intakeSelection`).
2. If the type needs a **new chip color/icon**, add a variant to `[src/services/sourceRefBadgeStyles.ts](src/services/sourceRefBadgeStyles.ts)` (`EntityBadgeVariant`).
3. Add search + mapper (e.g. extend `[src/hooks/useIntakeEntrySearch.ts](src/hooks/useIntakeEntrySearch.ts)` and a `*Mapper.ts` service) so results become an `IntakeEntrySearchResult` union member.
4. Extend `[src/types/startingPoint.ts](src/types/startingPoint.ts)` (`StartingPointData` and optional identity fields in `[src/services/investigationNavigation.ts](src/services/investigationNavigation.ts)` / `[src/services/investigationSessionKey.ts](src/services/investigationSessionKey.ts)` when the type participates in session identity).
5. Add a fields adapter in `[src/services/intakeSelection.ts](src/services/intakeSelection.ts)` (maps domain DTO → `IntakeSelectionFields`) and use `[buildIntakeSelectionDisplay](src/services/intakeSelection.ts)` for label/detail/subDetail lines.
6. Render with `[SelectionDetailBadge](src/components/incident/SelectionDetailBadge.tsx)`: spread `buildIntakeSelectionFrom…()` and pass `onClear` for dismissible intake chips. Unified search section headers read `searchSectionLabel` from config via `INTAKE_SELECTION_KINDS`.
7. Add tests (`[intakeSelection.test.ts](src/services/intakeSelection.test.ts)`, `[cdfViews.test.ts](src/services/cdfViews.test.ts)`, and UI tests when wiring new pages).

Chip label/detail/subDetail formatting is **config-driven** in `cdfViews.ts` — avoid new per-type React chip components. Notification problem-description copy uses the separate `intake` block on the view (not `intakeSelection`).

Update `[specs/002-asset-intake/spec.md](specs/002-asset-intake/spec.md)` if user-visible intake behavior or CDF views read change (see `[AGENTS.md](AGENTS.md)` §0).

---



## Customizing for a customer deployment

Use [SETUP-INSTRUCTIONS.md](./SETUP-INSTRUCTIONS.md) for the full new-project guide (org/project, data model, agents, deploy, verification). The checklist below highlights the main touchpoints; defaults point at `cog-demos` / `atlas-demo`.

### 1. Flows app identity and deployment target

**File:** `[app.json](app.json)`


| Field                                             | Purpose                                             |
| ------------------------------------------------- | --------------------------------------------------- |
| `name`, `description`, `externalId`, `versionTag` | App metadata in Fusion                              |
| `deployments[]`                                   | Org, CDF project, cluster `baseUrl`, CI credentials |
| `application.defaultAgentIds`                     | Maps logical slots → CDF agent `externalId` values  |


Example deployment entry:

```json
{
  "org": "customer-org",
  "project": "customer-prod",
  "baseUrl": "https://<cluster>.cognitedata.com",
  "published": false,
  "deployClientId": "<service-principal-client-id>",
  "deploySecretName": "CUSTOMER_PROD_DEPLOY_SECRET"
}
```

For CI, set the env var named in `deploySecretName` before non-interactive deploy.

### 2. Branding and copy

**Files:**


| File                                                                           | Purpose                                                                                      |
| ------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------- |
| `[src/config/branding.ts](src/config/branding.ts)`                             | Product name, tagline, landing page copy, agent display name, and logo asset imports         |
| `[src/assets/branding/](src/assets/branding/)`                                 | Logo files (default: `logomark-small.svg`)                                                   |
| `[src/components/layout/Navigation.tsx](src/components/layout/Navigation.tsx)` | Header logo size and layout (Tailwind classes on the `<img>`, e.g. `h-8 w-8 object-contain`) |


Add or replace logo assets under `src/assets/branding/`, import them in `branding.ts`, and set `logo.light` / `logo.dark`. To change how large the logo appears in the header, edit the `className` on the logo `<img>` in `Navigation.tsx` — not `branding.ts`.

### 3. CDF data model views

**Files:** `[src/services/views.ts](src/services/views.ts)`, `[src/services/cdfViews.ts](src/services/cdfViews.ts)`

Central `VIEWS` map (space, externalId, version) for assets, equipment, files, and time series. Per-view **search**, **canvas**, **preview**, **intake** (problem-description copy), and **intakeSelection** (chip/search-section display) config live in `[src/services/cdfViews.ts](src/services/cdfViews.ts)`. Chip colors/icons use `[src/services/sourceRefBadgeStyles.ts](src/services/sourceRefBadgeStyles.ts)`; `[src/services/intakeSelection.ts](src/services/intakeSelection.ts)` builds label/detail lines from view config. v1 defaults use Cognite Core (`cdf_cdm`) and IDM (`cdf_idm`); retarget spaces in `cdfViews.ts` per customer.

For **adding** a new evidence type, see [Adding an evidence type](#adding-an-evidence-type) above. For **adding** a new intake starting-point type (e.g. incidents), see [Adding an intake starting-point type](#adding-an-intake-starting-point-type).

### 4. CDF agents (toolkit)

Agents are defined as YAML under `[toolkit/modules/rca_troubleshooting/agents/](toolkit/modules/rca_troubleshooting/agents/)`. `application.defaultAgentIds` in `app.json` must match each YAML `externalId` — `npm test` and `npm run build` validate this automatically.


| Slot           | `app.json` key  | Toolkit YAML `externalId` |
| -------------- | --------------- | ------------------------- |
| Data retrieval | `dataRetrieval` | `rca-data-retrieval`      |
| RCA analysis   | `rcaAnalysis`   | `rca-analysis`            |


To rename agents for a customer, change the YAML `externalId` and the matching `app.json` entry, then redeploy agents to that CDF project.

**Toolkit environment:** edit `[toolkit/config.dev.yaml](toolkit/config.dev.yaml)` and `[toolkit/config.prod.yaml](toolkit/config.prod.yaml)` — set `environment.project` and keep `rca_troubleshooting` in `selected`.

Agent instructions and tools: edit the `*.Agent.yaml` files. Data retrieval defaults to **query-tool only** (no Python tools), but if the agent is having trouble retrieving data, custom Python tools can be added.

When adding a new evidence bucket, also follow [Adding an evidence type](#adding-an-evidence-type) (registry + `rca-data-retrieval.Agent.yaml`).

More detail: `[toolkit/README.md](toolkit/README.md)`.

### 5. What not to customize in v1 (by design)

- Custom enterprise data models — use CDM/IDM views in `cdfViews.ts` unless you explicitly retarget spaces
- ISO 14224 reference panels — bundled static data in `src/data/iso14224Reference.ts`

Evidence types (files, time series, notifications, work orders, related assets) are in scope; see [Adding an evidence type](#adding-an-evidence-type) and `[specs/004-data-retrieval/spec.md](specs/004-data-retrieval/spec.md)`.

Feature behavior and CDF touchpoints are documented per feature under `[specs/](specs/)`.

---



## Deploying

Deployment has two parts: **CDF agents** (Toolkit) and the **Flows app** (Dune/CLI). The repo script runs both in order.

### Prerequisites

1. **Cognite Toolkit** (`cdf`) installed and authenticated in `toolkit/`:
  ```bash
   cd toolkit
   cp env.template .env   # edit placeholders; or run cdf auth init to create .env interactively
   cdf auth verify
  ```
   Auth uses a `.env` file in `toolkit/`, not the YAML config files. Start from `[toolkit/env.template](toolkit/env.template)` for the required variables and example values for this repo's default project/cluster.
2. **Node dependencies** built at repo root (`npm install`).



### npm deploy scripts


| Command                 | What it does                                                   |
| ----------------------- | -------------------------------------------------------------- |
| `npm run deploy`        | **Full stack:** agents → test → build → interactive app deploy |
| `npm run deploy:agents` | Toolkit agents only                                            |
| `npm run deploy:app`    | App only (test → build → deploy)                               |
| `npm run deploy:ci`     | Full stack, non-interactive (env-var auth for app)             |
| `npm run deploy:flows`  | Interactive app deploy only (skip agents)                      |


**Options** (pass to `node scripts/deploy-all.mjs`):

```bash
node scripts/deploy-all.mjs --env prod          # use toolkit/config.prod.yaml for build
node scripts/deploy-all.mjs --agents-only
node scripts/deploy-all.mjs --app-only --skip-tests
node scripts/deploy-all.mjs --dry-run           # print commands without running
node scripts/deploy-all.mjs -d atlas-demo       # pick app.json deployment by project name
```



### Manual agent deploy

From `toolkit/`:

```bash
cdf build --config-yaml=config.dev.yaml
cdf deploy
```

`--config-yaml` applies to **build** only (selects project and modules). Deploy reads artifacts from `build/`.

Optional: `cdf deploy --dry-run` before a real deploy.

### Manual app deploy

```bash
npm test && npm run build
npx @cognite/cli@latest apps deploy --interactive --skip-build \
  --org cog-demos --project atlas-demo --base-url https://az-eastus-1.cognitedata.com
```

Flags can be omitted to use interactive prompts. For CI, use `deploy:ci` and set the `deploySecretName` secret from `app.json`.

### Typical first-time deploy to a new project

1. Update `app.json` `deployments[]` and `toolkit/config.<env>.yaml` `project`.
2. `cd toolkit && cp env.template .env` (edit placeholders) && `cdf auth verify`
3. From repo root: `npm run deploy` (or `npm run deploy:agents` then `npm run deploy:app`).
4. Open the app in Fusion and run through **New Investigation** → data retrieval to confirm agents respond.

---



## Repository layout

```
PRD.md                   # Product requirements (scope, workflow, data model)
SETUP-INSTRUCTIONS.md    # New CDF project setup guide
app.json                 # Flows app manifest + agent ID map + deployment targets
src/config/branding.ts   # Customer-facing copy and logo imports
src/components/layout/Navigation.tsx  # Header logo sizing (Tailwind on <img>)
src/config/appAgents.ts  # Runtime agent IDs (reads app.json; validated against toolkit YAML)
src/services/views.ts    # CDM view references
src/services/cdfViews.ts # View constants; search/canvas/preview/intake/intakeSelection config
src/services/sourceRefBadgeStyles.ts # Chip/badge colors and icons (evidence + intake)
src/services/intakeSelection.ts      # Build intake chip lines from view config
src/services/dataRetrievalTypes.ts # Evidence type registry (see specs/004-data-retrieval)
src/components/incident/SelectionDetailBadge.tsx # Intake chips (optional onClear) + summary badges
toolkit/                 # CDF Toolkit module + agent YAML (env.template → .env for auth)
scripts/deploy-*.mjs     # Unified deploy orchestration
specs/                   # Spec-kit feature specs (behavior reference)
```



## Further reading

- [PRD.md](./PRD.md) — product requirements, workflow acceptance criteria, constraints
- [SETUP-INSTRUCTIONS.md](./SETUP-INSTRUCTIONS.md) — deploy to a new org/project, data model, agents, verification
- [Adding an evidence type](#adding-an-evidence-type) (registry checklist → `specs/004-data-retrieval/spec.md`)
- [Adding an intake starting-point type](#adding-an-intake-starting-point-type) (`specs/002-asset-intake/spec.md`)
- [Cognite Toolkit](https://docs.cognite.com/cdf/deploy/cdf_toolkit/)
- [Deploy a Flows app](https://docs.cognite.com/cdf/flows/guides/deploying)
- [Toolkit auth](https://docs.cognite.com/cdf/deploy/cdf_toolkit/guides/auth) (`.env`, interactive / device code / client credentials)

