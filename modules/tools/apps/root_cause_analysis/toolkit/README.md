# CDF Toolkit — RCA Troubleshooting agents

> **Deploy and customer customization:** see the repo root [`README.md`](../README.md) for the full guide (Flows app + agents, per-customer checklist).

Semantic agent `externalId` values are defined in agent YAML and referenced from `app.json`. `npm test` / `npm run build` validate they stay aligned (`src/config/validateAgentIds.ts`).

| Semantic ID | File | Role |
|-------------|------|------|
| `rca-data-retrieval` | `agents/rca-data-retrieval.Agent.yaml` | Query-only evidence gathering (files, time series, notifications, work orders, related assets) |
| `rca-analysis` | `agents/rca-analysis.Agent.yaml` | Draft RCA (spec 005) |

## Deploy agents

From the `toolkit/` directory, with [Cognite Toolkit](https://docs.cognite.com/cdf/deploy/cdf_toolkit/) authenticated to the target project:

```bash
cd toolkit
cdf build --config-yaml=config.dev.yaml
cdf deploy
```

`--config-yaml` applies to **build** only (it picks the CDF project and modules). Deploy reads from the `build/` output. Use `config.prod.yaml` for production.

Optional dry-run before deploying:

```bash
cdf deploy --dry-run
```

### Unified deploy (agents + Flows app)

From the repo root, `npm run deploy` runs the full pipeline:

1. `cdf build --config-yaml=config.<env>.yaml` + `cdf deploy` (toolkit)
2. `npm test` + `npm run build`
3. `dune apps deploy` to the matching `app.json` deployment

| Script | Purpose |
|--------|---------|
| `npm run deploy` | Full stack (agents + test + build + interactive app deploy) |
| `npm run deploy:agents` | Toolkit agents only |
| `npm run deploy:app` | Flows app only (test → build → deploy) |
| `npm run deploy:ci` | Full stack, non-interactive (env-var auth) |
| `npm run deploy:flows` | Interactive app deploy only (no agents) |

Options (pass through to the Node scripts):

```bash
node scripts/deploy-all.mjs --env prod
node scripts/deploy-all.mjs --agents-only
node scripts/deploy-all.mjs --app-only --skip-tests
node scripts/deploy-all.mjs --dry-run
```

`--env` selects `toolkit/config.<env>.yaml` and matches the CDF `project` to an `app.json` deployment entry.

## App wiring

`app.json`:

```json
"defaultAgentIds": {
  "dataRetrieval": "rca-data-retrieval",
  "rcaAnalysis": "rca-analysis"
}
```

Keys must match slots in `application.defaultAgentIds` (`dataRetrieval`, `rcaAnalysis`).

## Design notes

- **Query-only retrieval** — no `runPythonCode` tools. The agent discovers and returns instance refs; the app enriches via DMS in later specs.
- **CDM + IDM scope** — `cdf_cdm` / `CogniteCore` / `v1` plus `cdf_idm` / `CogniteProcessIndustries` / `v1` (`CogniteNotification`), matching `src/services/views.ts`.
