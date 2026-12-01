# Plan: Standardize the Root Cause Analysis app as a library module

Date: 2026-12-01
Status: active
Branch: `rca-templated-app` (no ticket; all groups stay on this branch, one staged change set per group — a human commits)

## 0. Goal & success criteria
- Goal: Make `modules/tools/apps/root_cause_analysis` a first-class Toolkit module and Flows app that matches the layout, toolchain, and doc shape of `modules/tools/apps/work_package_generator` (WPG), with no hard-coded projects, orgs, clusters, or customer names.
- Success criteria (observable, testable):
  - [ ] The app folder is itself the Toolkit module: `module.toml`, `default.config.yaml`, and `agents/` sit at the app root, and `toolkit/` no longer exists.
  - [ ] `modules/packages.toml` has a `root_cause_analysis` pack (`id = "dp:root_cause_analysis"`, `canCherryPick = false`) listing `tools/apps/root_cause_analysis`, and `mixpanel/module_lookup.csv` has its row. `python validate_packages.py` and `uv run pytest` pass.
  - [ ] Agent YAML `externalId`, `name`, `description`, and `model` come from `rca_*` Toolkit variables, and a vitest drift test keeps `app.json` `application.defaultAgentIds` aligned with `default.config.yaml`.
  - [ ] `rg -i "cog-demos|atlas-demo|az-eastus|valhall|davidaschneider|dave.schneider|flows-OOTB-apps|~/repos/dune"` over the app folder (excluding `node_modules`, `package-lock.json`) returns nothing.
  - [ ] `app.json` uses WPG's placeholders (`ORG`, `PROJECT`, `BASE_URL`, `CLIENT_ID`, `SECRET_NAME`). The running app no longer reads `app.json` `deployments` for org or cluster.
  - [ ] Toolchain matches WPG: React 19, TypeScript 7, Vite 8, Vitest 5, Biome (lint + format), ESLint only for `aura/no-overriding-styles`, `@cognite/aura` 1.47527.0 with per-component subpath imports, `@cognite/app-sdk` ^0.11, `scripts/build.mjs`. The `package.json` script names are identical to WPG's.
  - [ ] `npm run type-check`, `npm run lint`, `npm run lint:aura`, `npm run format:check`, `npm test`, and `npm run build` all pass in the app folder.
  - [ ] `src/work_package_backend/` is renamed to `src/canvas-builder/`, stripped of exports RCA does not use, and has a `README.md` saying where it came from.
  - [ ] Docs follow the WPG shape: one `README.md` in WPG's section structure, plus `PRD.md`, `App-Brief.md` (placeholders), and spec-kit (`specs/`, `.specify/`, `AGENTS.md`, `CLAUDE.md`) kept. `SETUP-INSTRUCTIONS.md`, `toolkit/README.md`, `skills-lock.json`, and the custom deploy scripts are gone.

## 1. Context (why)
The RCA app was copied into the library repo from a standalone repo (`flows-OOTB-apps`) and does not meet repo standards yet. It has to ship through `packages.zip` the same way WPG does, so customers can `cdf modules add` it and deploy with their own Toolkit project.

Gaps found during review (WPG is the reference; `context_quality_dashboard` is the precedent for keeping spec-kit):

| Area | RCA today | WPG / repo standard |
| --- | --- | --- |
| Toolkit layout | Nested Toolkit project in `toolkit/` (`cdf.toml`, `config.dev/prod.yaml`, `env.template`, `modules/rca_troubleshooting/` with `package_id = "custom"`) | App folder *is* the module: `module.toml`, `default.config.yaml`, `agents/`, `data_modeling/` at root |
| Registry | Not in `packages.toml` or `mixpanel/module_lookup.csv` | Own pack `dp:work_package_generator`; every module id needs a mixpanel row (`tests/test_packages_registry.py`) |
| Identifiers | `app.json`, `manifest.json`, `toolkit/config.*.yaml`, `env.template`, `src/utils/fusionUrl.ts` fallbacks use `cog-demos` / `atlas-demo` / `az-eastus-1`; comments and one agent prompt mention Valhall; `App-Brief.md` has a named person and another repo URL | No hard-coded project/cluster/customer ids (AGENTS.md, `.gemini/styleguide.md`); placeholders in `app.json`; base URL from the host |
| Agent YAML | Literal kebab-case ids (`rca-data-retrieval`, `rca-analysis`), literal models | Variables from `default.config.yaml`; naming rule `agent_{domain}_{intent}` |
| Agent-id check | `src/config/validateAgentIds.ts` run by `vite-node` before `test` and `build` | Vitest drift test with `?raw` YAML imports (`src/app-config/toolkit-drift.test.ts`) |
| Toolchain | React 18, TS 5, Vite 7, ESLint with import/quote rules, Aura 0.3 barrel imports (31 files), app-sdk 0.8, `vite-plugin-mkcert`, single quotes, 2-space | React 19, TS 7, Vite 8, Biome (double quotes, tabs), Aura 1.47 subpath imports, app-sdk 0.11 `mkcertPlugin`, `scripts/build.mjs` |
| Deploy | Custom `scripts/deploy-all.mjs` + `scripts/lib/*` wrapping `cdf build`/`deploy` and the CLI | `npm run deploy` = `npx @cognite/cli@latest apps deploy --interactive`; Toolkit is run from the customer's repo root |
| Copied code | `src/work_package_backend/` (copy of WPG canvas builder, used by ~18 RCA files; `index.ts` has a malformed `export {} from` block) | Vendored code is isolated and documented (`src/canvas-preview/README.md`) |
| Docs | README + 817-line `SETUP-INSTRUCTIONS.md` + `toolkit/README.md` + PRD + App-Brief + 7 spec-kit specs + AGENTS.md (references local `~/repos/...` paths) | README in a fixed structure (Overview, Module Components, Deployment, Module Structure, Support) + PRD + SPEC + App-Brief |

Decisions already made with the user:
- **Config node: not in this plan.** Views stay compiled in `src/services/views.ts` and `cdfViews.ts`. A WPG-style config node is parked (section 6).
- **Toolchain: full migration in this plan** (dependencies, Biome, build script).
- **`src/work_package_backend/`: keep vendored**, rename, prune, document.
- **Registry: its own pack** `dp:root_cause_analysis`, not cherry-pickable (same as WPG).
- **Docs: the WPG shape, but keep spec-kit** (`specs/`, `.specify/`, `AGENTS.md`, `CLAUDE.md`), as `context_quality_dashboard` does.
- **Plan location and branch:** `plans/active/`, no ticket, stay on `rca-templated-app`.

Spec docs read: WPG `README.md`, `package.json`, `vite.config.ts`, `vitest.config.ts`, `biome.json`, `eslint.config.mjs`, `tsconfig*.json`, `scripts/build.mjs`, `agents/*.Agent.yaml`, `default.config.yaml`, `module.toml`, `app.json`, `manifest.json`, `App-Brief.md`, `src/app-config/toolkit-drift.test.ts`; RCA `README.md`, `SETUP-INSTRUCTIONS.md` (headings), `PRD.md` (headings), `AGENTS.md`, `App-Brief.md`, `toolkit/**`, `scripts/**`, `src/config/**`, `src/services/views.ts`, `src/utils/fusionUrl.ts`, both agent YAMLs; repo `AGENTS.md`, `.claude/skills/ai-agent-coding-workflow/SKILL.md`, `modules/packages.toml`, `tests/test_packages_registry.py`, `tests/registry_helpers.py`, `~/.claude/rules/cdf.md`.

## 1.5. Relevant Historical Learnings
No `PROJECT_LEARNINGS.md` in the repo.

- Skill: `ai-agent-coding-workflow` (project-local, `.claude/skills/`) — governs this repo: never commit or push, run the §6 gate (ruff, pyright, pytest, validate, build plus a comparison with the latest `packages.zip`), do the §7 style-guide sweep and an independent review, then stop.
- Skill: `cdf-naming-check` — agent external ids and Toolkit variable names (`agent_{domain}_{intent}`).
- Skill: `cog-vd-audit` — required for a new module per CONTRIBUTING.md.
- Skill: `dependencies-audit` — Group D dependency migration and `npm audit` overrides.
- Skill: `design` (Aura) — Aura 0.3 → 1.47 component and import migration in Group D.
- Skill: `test-driven-development` — every group starts with a red test.
- Skill: `verification-before-completion` — final evidence.
- Skill: `documentation` — Group E README rewrite.
- Rule: `~/.claude/rules/cdf.md` — "Get base URL and token from `HostAppAPI`. Never hardcode." (drives the `fusionUrl.ts` change in Group B).
- WPG precedent: commit `0f4e8e8a` (`refactor(tools): make work package generator a standalone package`) shows the exact registry edits — `packages.toml`, `mixpanel/module_lookup.csv`, `module.toml`.

## 2. Files to change
All paths are relative to `modules/tools/apps/root_cause_analysis/` unless they start with `modules/`, `mixpanel/`, or `tests/`.

| File | Change | Why |
|------|--------|-----|
| `module.toml` (new) | `title = "Root Cause Analysis Application"`, `id = "dp:root_cause_analysis:root_cause_analysis"`, `package_id = "dp:root_cause_analysis"`, description | App folder becomes the module (WPG layout) |
| `default.config.yaml` (new) | `rca_*` variables for both agents (external id, name, description, model) | Parameterize the agent YAML |
| `agents/agent_rca_data_retrieval.Agent.yaml`, `agents/agent_rca_analysis.Agent.yaml` | `git mv` from `toolkit/modules/rca_troubleshooting/agents/*`, then use the variables | WPG layout + naming rule |
| `toolkit/**` | Delete (`cdf.toml`, `config.*.yaml`, `env.template`, `README.md`, `modules/rca_troubleshooting/module.toml`) | The nested Toolkit project is replaced by the module |
| `modules/packages.toml` | Add `[packages.root_cause_analysis]` | Register the pack |
| `mixpanel/module_lookup.csv` | Add `dp:root_cause_analysis:root_cause_analysis,Root Cause Analysis Application` | Required by `test_every_module_id_has_a_mixpanel_lookup_row` |
| `tests/test_packages_registry.py` | Add a test for the RCA pack and module spec | Pin the registry entry |
| `app.json` | WPG placeholders in `deployments`, drop `published`, rename `name`; update `application.defaultAgentIds` to the new agent ids | No hard-coded ids |
| `manifest.json` | Replace the cluster `frame-src` entry with WPG's Google Fonts entries | No hard-coded cluster; Aura 1.x loads its fonts from Google |
| `src/config/toolkit-drift.test.ts` (new) | `?raw` imports of `default.config.yaml` and `agents/*.Agent.yaml`; assert ids align with `app.json` | Replaces the `vite-node` validator |
| `src/config/validateAgentIds.ts`, `src/config/runValidateAgentIdsCli.ts`, `scripts/lib/run-validate-agent-ids.mjs` | Delete | Replaced by the drift test |
| `src/config/appAgents.ts`, `src/config/appAgents.test.ts` | Keep the reader; update the test's expected ids | New agent ids |
| `src/services/rcaAgentConstants.ts`, `src/hooks/useHostApp.ts` (+ tests listed by `rg -l "rca-data-retrieval\|rca-analysis\|rca-troubleshooting" src`) | Update agent-id literals; leave the app id and resource URI alone unless §7 Q1 says otherwise | Follow the agent rename |
| `src/utils/fusionUrl.ts`, `src/utils/fusionUrl.test.ts` | Stop importing `app.json`; take the cluster from the SDK/host base URL or the `cluster` query param and the org from the Fusion hostname; remove the `cog-demos` / `az-eastus-1` fallbacks; return no link when the org cannot be found | No hard-coded ids; `cdf.md` rule |
| `src/services/views.ts`, `src/services/cdfViews.ts`, `src/services/fetchNotificationsForAsset.ts`, `src/services/rcaAnalysisAgent.ts` (+ their tests) | Replace "Valhall" wording with neutral wording ("the shipped Cognite Core mapping") | No customer names. The `rcaAnalysisAgent.ts` change edits prompt text, so a human reviews it. |
| Tests using `atlas-demo` / `cog-demos` (`src/test/createMockCogniteClient*.ts`, `useAgentAvailability.test.tsx`, `useAssetDetails.test.tsx`, `cdfHttp.test.ts`, `agentChat.test.ts`, `TimeSeriesEvidencePreview.test.tsx`, `useHostApp.test.ts`, `utils/api/index.test.ts`) | Use `test-project` / `test-org` / `test-space` | No demo ids |
| `.gitignore` | Align with WPG (add `.*.env`, `.cursor/`, `.gemini/`, `skills-lock.json`, `components.json`, `knip.json`, `reviews`, `qa`, `*.log`, `.cache/`, `*.zip`); drop the `toolkit/*` lines; keep `.cognite-bundles`, `app.json.*`, `.env-*` | Repo standard |
| `.aiignore` (new), `env.example` (new) | Copy from WPG | Repo standard |
| `skills-lock.json` | Delete (now git-ignored) | WPG ignores it |
| `src/work_package_backend/**` → `src/canvas-builder/**` | `git mv`; update imports in the ~18 files; delete files and exports nothing in RCA imports (start with `services/orchestrator.ts` and the malformed `export {} from './services'` block in `index.ts`); add `src/canvas-builder/README.md` | Keep vendored, prune, document |
| `package.json`, `package-lock.json`, `.npmrc` | WPG versions, scripts, `packageManager`, `overrides`; keep RCA-only runtime deps (`@kenjiuno/msgreader-web-ng`, `@tabler/icons-react`, `dompurify`, `react-error-boundary`, `react-pdf`, `utif`) and `fake-indexeddb` (3 tests use it); remove `@eslint/js`, `eslint-plugin-*`, `globals`, `autoprefixer`, `postcss`, `vite-node`, `vite-plugin-mkcert`; `.npmrc` = WPG's (`legacy-peer-deps=true`) plus `engine-strict=true` | Toolchain parity |
| `biome.json` (new), `eslint.config.mjs` | Copy WPG's `biome.json` (drop the `canvas-preview` override; add one for `src/canvas-builder/**` only if needed); ESLint becomes WPG's Aura-only config | Toolchain parity |
| `scripts/build.mjs`, `scripts/eslint-ts6-preload.cjs`, `src/build-script.test.ts` (new) | Copy from WPG | Build/type-check parity |
| `scripts/deploy-all.mjs`, `scripts/deploy-agents.mjs`, `scripts/lib/deploy-agents.mjs`, `scripts/lib/deploy-utils.mjs` | Delete | Toolkit deploys from the customer repo; app deploys via `npm run deploy` |
| `vite.config.ts`, `vitest.config.ts`, `vitest.setup.ts`, `tsconfig.json`, `tsconfig.node.json`, `index.html` | WPG shape (`import.meta.dirname`, `mkcertPlugin`, `manifestCspPlugin` serve-only, `Permissions-Policy` header, `mergeConfig`, Aura inline, `maxWorkers: 4`, coverage thresholds 80/80, no `baseUrl`); keep RCA's `pdfjs-dist` dedupe/exclude and dev-watch ignores | Toolchain parity |
| `src/**/*.ts(x)` using `@cognite/aura/components` (31 files + 1 subpath), `@cognite/app-sdk` (30 imports), React 18 types | Port to Aura 1.47 subpath imports and changed component APIs, app-sdk 0.11, React 19 | Dependency upgrade |
| `src/**` (all) | One mechanical `biome format --write .` + `biome check --write .` pass, in its own change set | Formatter parity |
| `README.md` | Rewrite in WPG's section structure, folding in `SETUP-INSTRUCTIONS.md` and `toolkit/README.md` | Simplify docs |
| `SETUP-INSTRUCTIONS.md` | Delete after folding | Simplify docs |
| `PRD.md` | Remove the default deployment line; update paths (`toolkit/` → `agents/`, `default.config.yaml`); point §15 at the new README | Accuracy |
| `App-Brief.md` | WPG placeholders for `owner`/`maintainer`; `repoUrl` = `https://github.com/cognitedata/library.git`; `externalId` per §7 Q1 | No personal identifiers |
| `AGENTS.md` | Remove §7 (local `~/repos/...` ports); update tool commands (Biome, `npm run type-check`), the quote style, and paths; keep the spec-kit section | Accuracy |
| `specs/001…007/spec.md` | Replace the `cog-demos`/`atlas-demo`/Valhall requirements (for example FR-008) with "the deployment target in `app.json`"; update `toolkit/` paths and agent ids | Accuracy, no demo ids |
| `CLAUDE.md`, `.specify/**` | No change | Kept per decision |

Siblings / parallel entry points checked:
- Agent ids are read in `src/config/appAgents.ts` (runtime) and were also read by `validateAgentIds.ts` (build). Both are covered.
- Org and cluster resolution: `src/utils/fusionUrl.ts` is the only reader of `app.json` `deployments`. Group B step 1 re-checks this with `rg "deployments" src`.
- WPG keeps its own copy of the canvas builder. This plan does not touch WPG.

User-listed files:
- [x] `modules/tools/apps/root_cause_analysis` (whole folder) — covered by the table above
- [x] `modules/tools/apps/work_package_generator` — reference only, no changes
- [x] `modules/tools/apps/*` (other apps reviewed: `qualitizer`, `context_quality_dashboard`) — reference only, no changes

## 2.5. Regression Protection
No `REGRESSION_LOCKS.md` file found. Behaviors at risk and how they are protected:

- **Agent wiring.** The app must still resolve both agent ids. Protected by `src/config/appAgents.test.ts` (updated) and the new `src/config/toolkit-drift.test.ts`.
- **Fusion deep links** (`fusionUrl.ts`) must still build correct links inside Fusion. Protected by the existing `fusionUrl.test.ts` and `evidenceFusionUrl.test.ts` cases for the in-Fusion path, plus new cases for "no app.json fallback".
- **Canvas export** (`populateRcaCanvas`, the `rcaCanvas*` sections, `useRcaCanvasExportViewModel`) after the `src/canvas-builder/` rename and prune. Protected by the existing tests, which must stay green without edits other than import paths.
- **UI after the Aura 1.x and React 19 upgrade.** Protected by the full vitest suite (about 170 test files) plus a manual smoke test in Fusion (`npm start`): landing, intake search, equipment overview, data retrieval, RCA analysis, report, canvas export.
- **Repo registry invariants.** Protected by `tests/test_packages_registry.py` (single-module packs are not cherry-pickable, mixpanel row) and `python validate_packages.py`.
- **Prompt behaviour.** The `rcaAnalysisAgent.ts` wording change is text-only. A human reviews the diff.

## 3. Test plan (failing tests to write first)
### Group 0: Baseline
- [ ] No new tests. Record the baseline results of `npm ci`, `npm test`, `npm run lint`, `npm run build`, and `npm run test:coverage` in section 5 so that later failures can be classified as pre-existing or new.

### Group A: Toolkit module and registry
- [ ] `tests/test_packages_registry.py::test_root_cause_analysis_is_its_own_pack` — `PACKAGES["root_cause_analysis"]` has id `dp:root_cause_analysis`, is not cherry-pickable, modules `["tools/apps/root_cause_analysis"]`; `module.toml` has the expected title/id/package_id — expected to FAIL (no pack, no `module.toml`)
- [ ] `tests/test_packages_registry.py::test_every_module_id_has_a_mixpanel_lookup_row` (existing) — expected to FAIL once `module.toml` exists and before the CSV row is added
- [ ] `src/config/toolkit-drift.test.ts` — (1) each `agents/*.Agent.yaml` has `externalId: "{{ rca_..._agent_external_id }}"` and templated `name`/`description`/`model`; (2) `app.json` `application.defaultAgentIds.dataRetrieval`/`.rcaAnalysis` equal the `default.config.yaml` defaults; (3) every agent YAML is referenced by exactly one slot — expected to FAIL (files not moved yet)

### Group B: Identifier hygiene
- [ ] `src/utils/fusionUrl.test.ts` — outside Fusion with no org, no link is built (not a `cog-demos` link); the cluster comes from the client/host base URL, not `app.json` — expected to FAIL
- [ ] Mechanical: the success-criteria `rg` returns nothing. This check goes into the Verify command, not a unit test.

### Group C: Vendored canvas builder
- [ ] `src/canvas-builder/index.test.ts` (or extend an existing test) — the public surface is exactly the exports RCA imports — expected to FAIL until the prune is done. Skip this test if the existing import graph already pins the surface; record the reason in section 5.

### Group D: Toolchain migration
- [ ] `src/build-script.test.ts` (copied from WPG) — `runBuild` stops at the first failing step — expected to FAIL (no `scripts/build.mjs`)
- [ ] The existing suite is the regression net. No new behaviour tests.

### Group E: Docs
- [ ] No unit tests. Verify that the links in `README.md` resolve (relative file links exist) and that the `rg` hygiene check stays empty.

## 4. Steps
### Group 0: Baseline (no file changes)
1. In the app folder, run `npm ci`, `npm test`, `npm run lint`, `npm run build`, and `npm run test:coverage`. Paste the pass/fail counts and the coverage summary into section 5.
2. At the repo root, run `uv sync --group dev && uv run pytest -q && python validate_packages.py` and record the results.

**Verify 0:** results recorded in section 5.

### Group A: Toolkit module and registry (~200 hand-written lines)
1. Write the failing tests from 3.A. Show them red.
2. `git mv toolkit/modules/rca_troubleshooting/agents/rca-data-retrieval.Agent.yaml agents/agent_rca_data_retrieval.Agent.yaml`, and the same for `rca-analysis` → `agents/agent_rca_analysis.Agent.yaml`.
3. Create `default.config.yaml` (comment style follows WPG):
   - `rca_data_retrieval_agent_external_id: agent_rca_data_retrieval`, `rca_data_retrieval_agent_name: RCA Data Retrieval Agent`, `rca_data_retrieval_agent_description: <current text without "spec" references>`, `rca_data_retrieval_agent_model: azure/gpt-5.6-terra`
   - `rca_analysis_agent_external_id: agent_rca_analysis`, `rca_analysis_agent_name: RCA Analysis Agent`, `rca_analysis_agent_description: <current text without "Expanded in spec 005">`, `rca_analysis_agent_model: azure/gpt-5.5`
4. In both agent YAMLs, replace the `externalId`, `name`, `description`, and `model` literals with `"{{ variable }}"`. Leave `instructions` and `tools` literal. Check that neither `instructions` block contains `{{`. If one does, add `# rules: ignore[UNRESOLVED-VARIABLE]` as WPG does.
5. Create `module.toml` (values in section 2).
6. Delete `toolkit/`.
7. Update `app.json` `application.defaultAgentIds` to the new ids. Write `src/config/toolkit-drift.test.ts` with `?raw` imports (WPG pattern). Add a `declare module "*.yaml?raw"` to `src/vite-env.d.ts` only if Vite's client types do not already cover `?raw`.
8. Delete `src/config/validateAgentIds.ts`, `src/config/runValidateAgentIdsCli.ts`, and `scripts/lib/run-validate-agent-ids.mjs`. Remove the `vite-node` pre-steps from the `build`/`test` scripts and the `validate:agents` script.
9. Update agent-id literals in `src/services/rcaAgentConstants.ts`, `src/hooks/useHostApp.ts`, and the tests found by `rg -l "rca-data-retrieval|rca-analysis" src`.
10. Add `[packages.root_cause_analysis]` to `modules/packages.toml` after `work_package_generator` (title "Root Cause Analysis", description from `module.toml`, `canCherryPick = false`). Add the mixpanel row.
11. Run the `cdf-naming-check` skill on the new ids and variables.

**Verify A:** `uv run pytest tests/test_packages_registry.py -q && python validate_packages.py && cd modules/tools/apps/root_cause_analysis && npm test && npm run build`

### Group B: Identifier hygiene (~250 hand-written lines)
1. Run `rg -n "deployments|appConfig|app.json" src` to confirm that `fusionUrl.ts` (and `appAgents.ts` for agent ids only) are the only runtime readers of `app.json`. If another reader shows up, STOP and report it.
2. Write the failing `fusionUrl.test.ts` cases from 3.B.
3. `fusionUrl.ts`: delete `getClusterFromConfig`, `APP_CONFIG`, and the `app.json` import. Take the cluster from the `cluster` query param or the client base URL, already available via `HostAppAPI`/`CogniteClient` (`cdf.md` rule). Take the org from the Fusion hostname. When the org is unknown, return `null`/`undefined` and make the callers hide the link. Callers are found with `rg "fusionUrl|buildFusion" src`; each one needs a test for the missing-link case.
4. Update the header comment examples to `<org>` / `<project>` / `<cluster>`.
5. Replace the demo ids in the test files listed in section 2.
6. Rewrite the Valhall wording in `views.ts`, `cdfViews.ts`, `fetchNotificationsForAsset.ts`, `rcaAnalysisAgent.ts`, and their tests. Flag the `rcaAnalysisAgent.ts` prompt edit for human review.
7. `app.json`: change `name` to "Root Cause Analysis"; set `deployments[0]` to `{ org: "ORG", project: "PROJECT", baseUrl: "BASE_URL", deployClientId: "CLIENT_ID", deploySecretName: "SECRET_NAME" }`; drop `published`; set `externalId` per §7 Q1.
8. `manifest.json`: copy WPG's Google Fonts permissions. Then run `rg -n -i "iframe|<frame" src` to confirm nothing frames the cluster. If something does, STOP and report.
9. `App-Brief.md`: placeholders for `owner`/`maintainer`, `repoUrl` = library repo, `externalId` = the `app.json` value.
10. Add `.aiignore` and `env.example` (copied from WPG), align `.gitignore`, delete `skills-lock.json`.

**Verify B:** `cd modules/tools/apps/root_cause_analysis && npm test && npm run lint && npm run build && rg -n -i "cog-demos|atlas-demo|az-eastus|valhall|davidaschneider|dave.schneider|flows-OOTB-apps|~/repos/dune" . -g "!node_modules" -g "!package-lock.json" -g "!specs/**" -g "!*.md"` (expect no output; Group E clears the `.md` files and specs)

### Group C: Vendored canvas builder (~150 hand-written lines, plus a mechanical rename)
1. `git mv src/work_package_backend src/canvas-builder`. Update the imports in the ~18 importing files (`rg -l "work_package_backend" src`).
2. List every symbol imported from `@/canvas-builder` outside the folder. Delete files and exports that are not reachable from those symbols, starting with `services/orchestrator.ts` (+ test) and the malformed `export {} from './services'` block in `index.ts`. If a deletion fails a test that does not belong to the deleted file, STOP and report it.
3. Write the surface test from 3.C (or record why it was skipped).
4. Add `src/canvas-builder/README.md` (short, modelled on WPG's `src/canvas-preview/README.md`): it was derived from WPG's canvas builder, what RCA uses it for, and that changes are not synced with WPG.

**Verify C:** `cd modules/tools/apps/root_cause_analysis && npm test && npm run lint && npm run build && rg -n "work_package_backend" . -g "!node_modules"` (expect no output)

### Group D: Toolchain migration (stage as four separate change sets)
**D1 — Config and dependencies (mechanical lockfile)**
1. Write or copy the failing `src/build-script.test.ts`. Copy `scripts/build.mjs` and `scripts/eslint-ts6-preload.cjs` from WPG.
2. Update `package.json`: `name: "root-cause-analysis"`, `packageManager`, `engines`, WPG's script set (delete the `deploy:*` scripts), WPG's dependency and devDependency versions, the RCA-only deps listed in section 2, and WPG's `overrides`. Delete `scripts/deploy-all.mjs`, `scripts/deploy-agents.mjs`, and `scripts/lib/`.
3. `.npmrc`: `legacy-peer-deps=true` + `engine-strict=true`.
4. Rewrite `vite.config.ts`, `vitest.config.ts`, `tsconfig.json`, and `tsconfig.node.json` in WPG's shape (RCA specifics listed in section 2). Keep RCA's `vitest.setup.ts` body and add nothing WPG-specific (RCA has no app-config fixture).
5. Delete `package-lock.json`, run `npm install`, and commit the regenerated lockfile as a mechanical change.

**D2 — Code migration** (split into two change sets if it exceeds 500 lines: Aura, then app-sdk/React 19)
1. Run `npm run type-check` and `npm test`, then fix the breakages. Aura imports move to `@cognite/aura/components/<name>` subpaths (31 files). Look up each component's 1.47 API with the `design` skill and the Aura package types; do not guess. Port app-sdk 0.8 → 0.11 (`CogniteSdkProvider`, `useCogniteSdk`, `connectToHostApp`, the vite plugins) using the 0.11 type definitions. Fix React 19 type breaks (`JSX` namespace, `ref` as a prop, `useRef` needs an argument).
2. If a library has no 1.47/0.11 equivalent for something RCA uses, STOP and report it (section 7).

**D3 — Lint config**
1. Add `biome.json` (from WPG). Replace `eslint.config.mjs` with WPG's Aura-only config.
2. Run `npm run lint`. Fix rule violations by hand when they are not auto-fixable. Do not disable rules beyond WPG's set without logging it in section 5.

**D4 — Mechanical format** (its own change set; contains no hand edits)
1. Run `npx biome check --write .` then `npx biome format --write .`.

**D5 — Coverage thresholds**
1. Run `npm run test:coverage`. If lines or branches are below 80% (compared with the Group 0 baseline), STOP and report, and do not lower WPG's threshold. Otherwise keep `thresholds: { lines: 80, branches: 80 }`.
2. Manual smoke test in Fusion via `npm start`: walk the six screens listed in section 2.5 and note the result in section 5.

**Verify D:** `cd modules/tools/apps/root_cause_analysis && npm run type-check && npm run lint && npm run lint:aura && npm run format:check && npm test && npm run test:coverage && npm run build`

### Group E: Docs (~500 lines net, mostly deletions)
1. Rewrite `README.md` using WPG's headings:
   - Title and one-line summary.
   - **Overview:** Features, How to use (the four steps from PRD §6), and pointers to PRD, `specs/`, and App-Brief.
   - **Module Components:** a Toolkit resources table with the two agents; the Flows app.
   - **Deployment:** Release flow; Prerequisites (Toolkit 0.9+, `agents = true` under `[alpha_flags]`, Node 22.12+); Adding the module; Build and deploy (`cdf build -c config.<env>.yaml -m root_cause_analysis`, dry-run, deploy); Variables; Access (capabilities table, condensed from SETUP §8); Setting up a new CDF project (get the code, `app.json` placeholders, data-model alignment condensed from SETUP §4.1–4.4 and §4.7, AI agents, deploy the app, sign/certify/activate adapted from WPG §8, verification checklist from SETUP §10).
   - **Module Structure:** tree, key technologies, scripts table (WPG's set), development conventions pointing to `AGENTS.md`, and "Extending the app" (evidence types and intake types, condensed from README and SETUP §11–12).
   - **Support:** known limitations ("views are compiled into the bundle; retargeting needs a rebuild"), troubleshooting, resources.
   - Put the Ask Atlas data-model brief prompt (SETUP §4.5) where §7 Q3 says.
2. Delete `SETUP-INSTRUCTIONS.md`.
3. Update `PRD.md`, `AGENTS.md`, `App-Brief.md` (if Group B missed anything), and `specs/*/spec.md` as described in section 2.
4. Check that every relative link in `README.md`, `PRD.md`, and `AGENTS.md` resolves.

**Verify E:** the full `rg` hygiene check from section 0 (no exclusions for `.md` or specs) returns nothing; `rg -n "SETUP-INSTRUCTIONS|toolkit/|deploy-all|deploy:agents|validate:agents" . -g "!node_modules" -g "!package-lock.json"` returns nothing.

### Group F: Repo gate and handoff (ai-agent-coding-workflow §6–§7)
1. At the repo root: `uv sync --group dev && ruff check . && ruff format --check . && pyright && uv run pytest && python validate_packages.py`.
2. `python build_packages.py`; list the archive and confirm that `root_cause_analysis/` is in it and contains `module.toml`, `default.config.yaml`, `agents/`, and no `node_modules`/`dist`. Compare with the latest `packages.zip` release; the only expected difference is the new module. Delete the local `packages.zip`.
3. Run `cog-vd-audit` and `cdf-naming-check`. Record `cdf-function`, `cdf-transformation`, `cdf-workflow`, `cdf-data-modeling`, and `cdf-dms-queries` as not applicable (no such resources), with that reason.
4. Do the style-guide sweep (§7 A–C) over the Python test diff, then run an independent read-only review subagent.
5. Stage everything and write the report and the PR text (`feat(tools): add root cause analysis app as a standalone package`). STOP. A human commits and pushes.

**Verify F:** every command above is green. The report lists counts, not just ticks.

## 5. Deviations (log during execution)

### Open-question answers (2026-12-01)
- Q1 = **rename** the app `externalId` to `root-cause-analysis` (NOT the proposed default). This widens Group B: `RCA_AGENT_SERVER_URI` and `HOST_APPLICATION_NAME` (`rca-troubleshooting`), the canvas tag externalId `rca-troubleshooting-rca` (`canvas-solution-tags.ts`), the `rca-troubleshooting://rca-draft` resource URI, and `useNavigationSessionPersistence.ts` (reads `app.json` `externalId`) all key off it.
- Q2 = rename agent ids. Q3 = collapsed `<details>` in README.
- Git baseline: user stages/commits the untracked app folder first, so groups can be staged as deltas.

### Freshness check (before any change)
1. The whole app folder is untracked (0 tracked files; `.gitignore` also ignores nothing relevant). `git mv` steps (A2, C1) do not apply until a baseline is committed.
2. `src/hooks/useNavigationSessionPersistence.ts` also imports `app.json` (`externalId` only). Plan B1 says only `fusionUrl.ts`/`appAgents.ts` read `app.json`. Not a `deployments` reader, but it is affected by Q1.
3. Hygiene `rg` also hits files not named in section 2: `src/hooks/useRelatedInstanceDetails.test.tsx`, `src/test/createMockCogniteClient.test.ts`, `src/services/cdfViews.test.ts`, `src/services/views.test.ts`, `src/services/fetchNotificationsForAsset.test.ts`. Mostly covered by "(+ their tests)" / the `createMockCogniteClient*` glob; `useRelatedInstanceDetails.test.tsx` is not listed.
4. Counts differ slightly: 19 files import `work_package_backend` (plan ~18); 33 files import `@cognite/aura` (plan 31 + 1).
5. Agent-id literal hits also include `src/work_package_backend/utils/canvas-solution-tags(.test).ts` (app-id style tag, not agent id), `AgentAvailabilityGate.test.tsx`, `agentAvailabilityService.test.ts`, `sseStreaming.test.ts`, `openAskAtlasPaia.test.ts`.
6. `modules/packages.toml` / mixpanel steps still match the code (WPG block at line 176; CSV row line 50).
7. `rg` hygiene also hits `toolkit/config.prod.yaml`, `toolkit/env.template` (deleted in A) and `.md`/spec files (E) as planned.
8. Environment: npm runs scripts under Windows PowerShell 5, so `&&` in npm scripts (`npm test`, `npm run build`) fails to parse. Scripts are run as separate commands; WPG's `scripts/build.mjs` (D1) removes the `&&` chains from `build`.

### Group 0 baseline
- `npm ci`: OK. `eslint .`: clean. `vite-node` agent-id validator: OK.
- `vitest run`: 149 files, 847 tests, all pass. `tsc`: exit 0. `vite build`: exit 0.
- `vitest --coverage`: lines 84.22, branches **69.2**, funcs 84.82, stmts 81.77. **Branches are already below the 80% threshold before any change**; D5 will hit its STOP condition regardless of the migration.
- Repo root: `uv run pytest -q`: 728 passed, 1 failed (`test_every_module_id_has_a_mixpanel_lookup_row`, pre-existing: `toolkit/modules/rca_troubleshooting/module.toml` has no `dp:` id). `python validate_packages.py`: fails for the same file. Both are fixed by Group A.

## 6. Not addressed
- WPG-style runtime config node for RCA (`data_modeling/` + `src/app-config/`): views, agent ids, prompt text, and limits read from CDF, so one bundle can serve every project. This is the follow-up plan.
- Icon library alignment (`@tabler/icons-react` → `lucide-react` as in WPG). Cosmetic only; it is not required by repo standards.
- Sharing one canvas-builder implementation between WPG and RCA instead of two vendored copies.
- Total branch size: the change exceeds the ~500-line PR guideline even without the mechanical changes (moves, lockfile, Biome format). The user chose a single branch; the human may split the staged groups into separate PRs at commit time.

## 7. Open questions
Confirm these before starting the group named in brackets. The plan uses the proposed default unless told otherwise.

1. **[Group B] App `externalId`.** Change `rca-troubleshooting` to `root-cause-analysis` to match the module (WPG pattern), or keep it so existing Fusion installs and the `rca-troubleshooting://rca-draft` Ask Atlas resource URI stay stable? **Proposed:** keep `rca-troubleshooting` (no runtime churn); change only the display `name`.
2. **[Group A] Agent external ids.** Rename `rca-data-retrieval` / `rca-analysis` to `agent_rca_data_retrieval` / `agent_rca_analysis` (naming rule), knowing that projects already running the old ids get new agents next to the old ones? **Proposed:** rename (the module is new to the library).
3. **[Group E] Ask Atlas data-model brief prompt** (about 150 lines in SETUP §4.5). **Proposed:** keep it in `README.md` inside a collapsed `<details>` block, rather than dropping it or adding another doc file.

## 8. Execution prompt
Paste this into the executing session:

```
Execute the plan at ./plans/active/2026-12-01_standardize-rca-app-module.md.

1. First, check the plan's freshness against the current code: open every file in section 2 and
   list any steps that are stale, already done, or no longer match the code. Report this list
   before changing anything. Confirm the section 7 open questions with the user before the group
   each one blocks.
2. Then execute group by group using superpowers:test-driven-development: write the group's
   failing tests first and show the red test output, then implement until green.
3. After each group, run that group's Verify command (typecheck + lint + related tests) and show
   the output. Do not start the next group until it passes.
4. If a step turns out to be wrong once you see the real code, STOP and report it. Do not
   improvise a different approach. Log it in section 5 (Deviations).
5. No `as any` / `as unknown` / `# type: ignore` workarounds. Never weaken lint rules or skip tests.
6. Stay within the files listed in section 2. Anything else goes in section 6 (Not addressed).
7. Re-read the plan file at each group boundary; the user may have edited it mid-execution.
8. Follow .claude/skills/ai-agent-coding-workflow/SKILL.md: never commit, push, or merge. Stage
   each group as its own change set (D1–D4 separately) and stop for a human to commit.
9. When all groups pass, run superpowers:verification-before-completion and show the evidence.
```
