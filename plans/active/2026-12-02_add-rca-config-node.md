# Plan: Move RCA configuration into a CDF data model config node

Date: 2026-12-02
Status: active
Starts after: `plans/active/2026-12-01_standardize-rca-app-module.md` is finished (user decision). Branch: `rca-templated-app` (user decision, no new branch); one staged change set per group.

## 0. Goal & success criteria
- Goal: The Root Cause Analysis (RCA) app reads every deployment-specific value and its LLM prompt text from one CDF config node deployed by its Toolkit module, as the Work Package Generator (WPG) does, so one app bundle serves any CDF project without a rebuild.
- Success criteria (observable, testable):
  - [x] `modules/tools/apps/root_cause_analysis/data_modeling/` contains the schema space `dm_sol_rca_app`, the instance space `inst_rca_app_config`, the `RCAConfig` container and view, the `RCAConfig_SOL` data model, and the `rca_config` node. `cdf build` on the module succeeds, and every node value comes from a `rca_*` variable in `default.config.yaml` or is a literal pinned by the drift test.
  - [x] `app.json` has no `application` block. `rg -n "appJson|app\.json" src --glob "!*.test.*"` only matches `useNavigationSessionPersistence.ts` (the storage key, which uses the app's own `externalId`).
  - [x] `src/services/views.ts` and `src/services/cdfViews.ts` have no view `space`/`externalId`/`version` literals and no property-name literals. Views, property mappings, and asset relations come from the loaded config.
  - [x] `rg -n --glob "!*.test.*" --glob "!src/app-config/**" "cdf_cdm|cdf_idm|cdf_industrial_canvas|cdf_apps_shared|IndustrialCanvasInstanceSpace|SolutionTagsInstanceSpace|CogniteDiagramAnnotation|fusion\.cognite\.com|cognitedata\.com|__unused__" src` returns nothing (excluding test helpers `src/__mocks__/**` and `src/test/**`).
  - [x] The record caps and batch sizes listed in §2 (`rcaDataCatalog.ts` `MAX_*`, notification and asset search limits, retrieve/upsert/delete batch sizes, annotation query limit, datapoint limit, prompt report-text cap) come from `config.limits`.
  - [x] The instruction text of the seven LLM prompts (RCA analysis, evidence retrieval, canvas layout, time-series selection, and the three Ask Atlas texts) comes from `config.prompts`. Golden tests show the rendered prompts are byte-identical to the prompts built today for the same inputs.
  - [x] Both agent YAMLs use the same `rca_*` Toolkit variables as the node for data model and view references (tool `dataModels` and the instruction examples), and a drift test fails if they diverge.
  - [x] When the node is missing, unreadable, invalid, or has an unsupported `schemaVersion`, the app shows a setup screen naming the space, node, and fix (the WPG `AppConfigGate` behaviour). There are no in-code defaults.
  - [x] `npm run type-check`, `npm run lint`, `npm run lint:aura`, `npm run format:check`, `npm test`, `npm run test:coverage`, `npm run build` pass in the app folder. At the repo root `uv run pytest`, `python validate_packages.py`, and `python build_packages.py` pass.
  - [x] `README.md` documents the config node (identifiers, sections, variables, access, how to edit it) in the WPG README's structure.

## 1. Context (why)
The standardization plan (2026-12-01) made RCA a Toolkit module but kept the views compiled into the bundle and parked "a WPG-style runtime config node" in its section 6. The user now wants every hard-coded or config value in a data model config, specifically `src/services/views.ts` and `app.json` `application` (`agentComments`, `defaultAgentIds`). Agents are already deployed by Toolkit and stay that way; only the ids and data model references the app and agents share move to config.

### Reference pattern (WPG, `modules/tools/apps/work_package_generator`)
- Toolkit `data_modeling/`: schema space `dm_sol_wpg_app`, instance space `inst_wpg_app_config` (kept out of scoped write grants), container and view `WPGConfig` (one `json` property per section plus `schemaVersion` int32, `name`, `description`), data model `WPGConfig_SOL`, node `wpg_config` filled from `wpg_*` variables (`# rules: ignore[UNRESOLVED-VARIABLE]` at the top because prompt templates contain `{{token}}`).
- `src/app-config/`: `config-location.ts` (fixed identifiers), `AppConfigService.ts` (lists data models in the schema space with `allVersions: false`, picks the latest `RCAConfig_SOL`, reads the view version from it, retrieves the node, maps errors to `schemaMissing | notFound | forbidden | invalid | unsupportedVersion | network`), `validate.ts` (strict parser that collects every issue path), `load.ts` (`installAppConfig` / `getAppConfig` / `resolveAppConfig(override?)`), `context.tsx` + `useAppConfig`, `useAppConfigLoaderViewModel.ts`, `AppConfigGate.tsx` (loading and setup screens), `prompt-template.ts` (`renderPromptTemplate`), `toolkit-drift.test.ts` (`?raw` YAML imports vs fixture and identifiers). `vitest.setup.ts` installs `src/__mocks__/app-config.fixture.json` for all tests.

### Decisions made with the user (2026-12-02)
- **Scope = groups 1 and 2 plus LLM prompt text.** In config: views, their property mappings and asset relations, agent ids, the Ask Atlas resource server URI, canvas and solution-tag views and spaces, the diagram annotation view, Fusion and cluster settings, record limits, and prompt instruction text. Stays in code: branding (`src/config/branding.ts`), UI copy and labels, icons, local storage keys, canvas styling and layout pixels, debounce and cache times, the ISO 14224 reference data, and the evidence registry (`dataRetrievalTypes.ts`).
- **Agent YAML uses the same Toolkit variables as the node**, with a drift test. The instruction examples stop hard-coding `cdf_cdm`/`cdf_idm` and view ids: they use the same variables (for example `"view_space": "{{ rca_notification_view_space }}"`), so they still name the exact views. The app does not inject view refs into agent prompts at runtime.
- **Sequencing:** this plan starts after the 2026-12-01 plan is finished, on the same branch (`rca-templated-app`).

### Design rules this plan sets
1. **No in-code defaults** (WPG parity). The test fixture is the only in-repo copy of config values outside the Toolkit YAML, and the drift test keeps them equal.
2. **Config holds data, code keeps behaviour.** View refs and property names move to config. UI labels, icons, storage keys, chip formatters (`formatAssetChipDetail` and similar), and `instanceKind` stay in `cdfViews.ts` and are merged with the config per view key.
3. **Prompt split:** instruction text moves to `config.prompts` as `{{token}}` templates. Computed data blocks (evidence JSON, data catalog, starting notification, ISO profile, related assets) and the JSON output schemas that the parsers depend on (`LAYOUT_JSON_SCHEMA`, `SELECTION_JSON_SCHEMA`) stay in code and are injected as **required** placeholders, so a config edit cannot desync a parser. Text that only appears under a condition becomes its own template key.
4. **Optional views replace `__unused__`.** `incident`, `limsSamplePoint`, and `limsResult` are optional view keys. The shipped node omits them, which means the same behaviour as today's placeholders.
5. **Validation with Zod.** `zod` 4.6.7 is already in the lockfile through `@cognite/app-sdk`. The plan makes it a direct dependency and writes the schema with `z.strictObject` (unknown keys inside a section are errors; unknown top-level properties are ignored, as in WPG). Issues are reported as `RCAConfig.<path>: <message>`, collected all at once. This replaces WPG's 1,345-line hand-written parser with a much smaller schema and follows the user's "validate with Zod" rule. It is a deliberate difference from WPG; record it in the README.
6. **Read config, don't import constants.** Module-level constants that hold view refs become functions that take an optional `AppConfig` and fall back to `resolveAppConfig()` (WPG's factory-default pattern). Hooks use `useAppConfig()`. Nothing reads config at module import time, because the config is loaded asynchronously.

### Config node shape (`RCAConfig` properties)
| Property | Type | Contents |
| --- | --- | --- |
| `schemaVersion` | int32 | `1`. The app rejects other values. |
| `name`, `description` | text | Shown in Fusion. |
| `dataModel` | json | `views`: required `asset`, `equipment`, `file`, `fileCategory`, `timeSeries`, `notification`, `workOrder`, `diagramAnnotation`; optional `incident`, `limsSamplePoint`, `limsResult`. Each is `{ space, externalId, version }`. |
| `viewMappings` | json | Per view key: `canvasDisplayProperties`, `previewDisplayProperties` (`null` = all scalars), `instancePreview` (`priorityProperties`, `titleProperty`, `statusProperty?`), `assetRelations` (`property`, `cardinality`, `refSource`), `search` (`searchProperties?`, `displayNameProperties`, `descriptionProperty?`), `intake.dateProperties`, `intakeSelection` (`displayLabelProperties`, `detailProperty?`). Only the keys each view has today. |
| `agents` | json | `dataRetrievalExternalId`, `rcaAnalysisExternalId`, `resourceServerUri` (today `RCA_AGENT_SERVER_URI` = `root-cause-analysis`). |
| `canvas` | json | `schemaSpace`, `instanceSpace`, `canvasView`, `instanceView`, `annotationView`. (The fallback canvas author is not config; it stays an RCA code constant, see Group E step 2.) |
| `solutionTag` | json | `view`, `instanceSpace`, `externalId` (`rca-troubleshooting-rca`, unchanged), `name`. |
| `fusion` | json | `hostSuffix` (`.fusion.cognite.com`), `searchWorkspace`, `canvasWorkspace` (both `industrial-tools`), optional `fallbackOrganization` (empty = none). |
| `cluster` | json | `apiHostSuffix` (`cognitedata.com`), `hostAliases`. |
| `limits` | json | Integers, listed in §2 under Group E. DMS request sizes are 1 to 1000; `annotationQueryLimit` is 1 to 10000. |
| `prompts` | json | `rcaAnalysis`, `rcaAnalysisEquipmentClassSuggested`, `rcaAnalysisEquipmentClassUnknown`, `rcaAnalysisSourceReferencing`, `evidenceRetrieval`, `canvasLayout`, `timeSeriesSelection`, `askAtlasContextPrefix`, `askAtlasContextSuffix`, `askAtlasSeedMessage`. Required and allowed placeholders are fixed per key (Group F). |

Spec docs read: RCA `app.json`, `src/services/views.ts`, `src/services/cdfViews.ts`, `src/config/appAgents.ts`, `src/config/branding.ts`, `src/services/rcaAgentConstants.ts`, `src/canvas-builder/config.ts`, `src/canvas-builder/utils/canvas-solution-tags.ts`, `src/services/rcaAnalysisAgent.ts`, `src/services/evidenceRetrievalAgent.ts`, `src/services/rcaCanvasLayoutLLM.ts`, `src/services/rcaCanvasTimeSeriesSelectionLLM.ts`, `src/services/rcaPaiaContext.ts`, `src/services/dataRetrievalTypes.ts` (registry), `src/services/fileCategory.ts`, `src/App.tsx`, `src/main.tsx`, both `agents/*.Agent.yaml`, `default.config.yaml`, `module.toml`, `plans/active/2026-12-01_standardize-rca-app-module.md`, `plans/notes.md`; WPG `data_modeling/*` (6 files), `default.config.yaml`, `app.json`, `vitest.setup.ts`, `src/app-config/{config-location,index,AppConfigService,load,validate,AppConfigGate,prompt-template,toolkit-drift.test}.ts(x)`, README (access sections).

## 1.5. Relevant Historical Learnings
No `PROJECT_LEARNINGS.md` in the repo. From the 2026-12-01 plan's deviations log:
- npm runs scripts under Windows PowerShell 5: run chained steps as separate commands.
- Branch coverage was below 80% before that plan started (69.2% → 72.4% so far). New `src/app-config/` code must carry its own tests so it does not lower coverage.
- The canvas solution tag `rca-troubleshooting-rca` is a persistent shared node; renaming it orphans tagged canvases. This plan moves it to config unchanged.
- "Open in Cognite Fusion" links disappear outside `*.fusion.cognite.com` since the `app.json` fallback was removed. The optional `fusion.fallbackOrganization` in this plan fixes that (WPG has the same field).

Skills:
- Skill: `ai-agent-coding-workflow` (project-local, `.claude/skills/`): repo governance. Plan approval, tasks under ~500 lines, §6 gate, §7 style sweep, stop for a human to commit.
- Skill: `cdf-data-modeling` (`cog-build-cdf-core`): container, view, data model, and space YAML; `json` properties; versioning the view together with the data model.
- Skill: `cdf-naming-check`: spaces `dm_sol_rca_app` / `inst_rca_app_config`, `RCAConfig`, `RCAConfig_SOL`, `rca_config`, and the new `rca_*` variables.
- Skill: `cdf-dms-queries`: `instances.retrieve` with a view source, and `dataModels.list` with `allVersions: false`.
- Skill: `cog-vd-audit`: required for module changes (CONTRIBUTING.md).
- Skill: `test-driven-development`: every group starts red.
- Skill: `verification-before-completion`: final evidence.
- Skill: `documentation`: Group G README section.
- Rule: `~/.claude/rules/cdf.md`: verify every property against the live view or the CDM YAML before putting it in `viewMappings`; use the SDK (`instances.retrieve`), not raw fetch.

## 2. Files to change
Paths are relative to `modules/tools/apps/root_cause_analysis/` unless they start with `modules/` or `tests/`.

| File | Change | Why |
|------|--------|-----|
| `data_modeling/dm_sol_rca_app.Space.yaml`, `data_modeling/inst_rca_app_config.Space.yaml` (new) | Schema and instance spaces | Fixed config location |
| `data_modeling/RCAConfig.Container.yaml`, `data_modeling/RCAConfig.View.yaml`, `data_modeling/RCAConfig_SOL.DataModel.yaml` (new) | Properties from the §1 table; view and model at `{{ rca_config_version }}` | WPG pattern |
| `data_modeling/rca_config.Node.yaml` (new) | The node; values from variables; `viewMappings` and `prompts` as one-line JSON literals | Single source of runtime config |
| `default.config.yaml` | Add `rca_config_version`, per-view `rca_<view>_view_space/_external_id/_version`, agent tool data model vars (`rca_core_data_model_*`, `rca_idm_data_model_*`), canvas, solution tag, Fusion and limit vars; drop the comment about `app.json` | Shared by node and agent YAML |
| `agents/agent_rca_data_retrieval.Agent.yaml`, `agents/agent_rca_analysis.Agent.yaml` | Tool `dataModels` and instruction examples use the variables; resource URI uses `rca_agent_resource_server_uri` | Agent and app stay aligned |
| `app.json` | Remove `application` (`agentComments`, `defaultAgentIds`) | Moves to the node |
| `package.json`, `package-lock.json` | Add `zod` as a direct dependency (version already in the lockfile) | Validator |
| `src/app-config/config-location.ts`, `types.ts`, `schema.ts`, `errors.ts`, `load.ts`, `AppConfigService.ts`, `context.tsx`, `useAppConfigLoaderViewModel.ts`, `AppConfigGate.tsx`, `prompt-template.ts`, `index.ts` (+ a `*.test.ts(x)` for each) (new) | WPG structure; `schema.ts` (Zod) replaces WPG's `validate.ts` | Load, validate, gate |
| `src/app-config/toolkit-drift.test.ts` (new) | Identifiers vs YAML; node literals vs fixture; agent YAML vars vs node vars; `# rules: ignore[UNRESOLVED-VARIABLE]` present | Drift protection |
| `src/__mocks__/app-config.fixture.json` (new), `vitest.setup.ts` | Fixture equal to the shipped node with defaults resolved; install it before every test | Tests have a config |
| `src/config/toolkit-drift.test.ts`, `src/config/appAgents.ts`, `src/config/appAgents.test.ts` | Delete the old drift test (replaced) and `appAgents.ts`; callers read `config.agents` | `app.json` no longer has agent ids |
| `src/services/agent/agentAvailabilityService.ts`, `src/services/evidenceRetrievalAgent.ts`, `src/services/openAskAtlasPaia.ts`, `src/services/rcaAnalysisAgent.ts`, `src/services/agent/agentChat.ts` (error text) | Agent ids from config; the error text points at the config node, not `app.json` | Agent ids |
| `src/services/rcaAgentConstants.ts`, `src/hooks/useHostApp.ts` | `RCA_AGENT_SERVER_URI` and `RCA_DRAFT_RESOURCE_URI` become functions of `config.agents.resourceServerUri`. Check `HOST_APPLICATION_NAME` in Group C step 1 | Group 2 identifier |
| `src/App.tsx` | Wrap the tree inside `CogniteSdkProvider` with `AppConfigGate` (outside `HostAppProvider`, `AgentAvailabilityGate`) | Config is loaded before anything reads it |
| `src/services/views.ts` | `VIEWS` constant → `getViews(config?)` built from `config.dataModel.views`; `ViewKey` stays a fixed union | View refs from config |
| `src/services/cdfViews.ts` | `*_VIEW` constants → `get*View(config?)` functions that merge code-side display metadata with `config.dataModel.views` and `config.viewMappings`; the lists (`CANVAS_CONFIGURED_VIEWS`, `INSTANCE_RETRIEVAL_VIEWS`, …) are built per call; optional views are skipped when absent | Mappings from config |
| 36 non-test importers of `services/views` / `services/cdfViews` (list with `rg -l --glob "!*.test.*" "services/(cdf)?[vV]iews" src`) and 12 test importers | Call the functions, passing a config in hooks via `useAppConfig()` | Follow the API change |
| `src/canvas-builder/config.ts`, `src/canvas-builder/constants.ts` (`DEFAULT_USER_ID` → `"root-cause-analysis"`, stays in code), `src/canvas-builder/utils/canvas-user.test.ts`, `src/canvas-builder/utils/canvas-solution-tags.ts`, `src/canvas-builder/services/canvas-builder.ts` (Fusion host, cluster suffix, workspace, batch sizes) | Read `config.canvas`, `config.solutionTag`, `config.fusion`, `config.cluster`, `config.limits` | Group 2 |
| `src/cognite-file-viewer/useDocumentAnnotations.ts` | `CogniteDiagramAnnotation` view and `QUERY_LIMIT` from config | Group 2 |
| `src/utils/fusionUrl.ts`, `src/utils/evidenceFusionUrl.ts` | Fusion host suffix, search workspace, optional fallback organization from config | Group 2 |
| `src/services/rcaDataCatalog.ts`, `src/services/notificationSearch.ts`, `src/services/assetSearch.ts`, `src/hooks/useIntakeEntrySearch.ts` (`ASSET_RESULT_LIMIT`), `src/services/fetchNotificationsForAsset.ts`, `src/services/enrichEvidence.ts`, `src/services/fetchRelatedInstanceDetails.ts`, `src/services/fetchInstanceDetails.ts`, `src/services/fileCategory.ts`, `src/utils/timeSeriesDatapoints.ts` (`MAX_DATAPOINTS_LIMIT`) | Limits from `config.limits` | Group 2 |
| `src/services/rcaAnalysisAgent.ts`, `src/services/evidenceRetrievalAgent.ts`, `src/services/rcaCanvasLayoutLLM.ts`, `src/services/rcaCanvasTimeSeriesSelectionLLM.ts`, `src/services/rcaPaiaContext.ts` | Build prompts with `renderPromptTemplate(config.prompts.<key>, values)`; `MAX_RCA_TEXT_CHARS` from `config.limits.maxPromptReportChars` | Prompt text from config |
| `README.md` | New "Config node" content in the Module Components, Deployment (variables, access, editing the node), and Support (setup-screen troubleshooting) sections | Docs |
| `PRD.md`, `specs/*/spec.md` that cite `views.ts`, `cdfViews.ts`, or `app.json` agent ids | Point at the config node (`rg -l "views\.ts|cdfViews|defaultAgentIds" PRD.md specs`) | Accuracy (AGENTS.md: specs track CDF views) |
| `AGENTS.md` (app) | Add "read config through `useAppConfig` / `resolveAppConfig`; do not add view or limit literals" | Keep the rule for later contributors |
| `modules/packages.toml`, `tests/` | No change expected. Group G confirms `build_packages.py` includes `data_modeling/` | Registry already lists the module |

Siblings / parallel entry points checked:
- Agent ids are read by `agentAvailabilityService.ts`, `evidenceRetrievalAgent.ts`, `openAskAtlasPaia.ts`, and `rcaAnalysisAgent.ts` (all via `appAgents`). All four are in the table.
- `app.json` readers: `appAgents.ts` (removed) and `useNavigationSessionPersistence.ts` (`externalId` storage key; stays because it is the app's identity in the deploy manifest).
- View refs outside `views.ts`/`cdfViews.ts`: `canvas-builder/config.ts`, `canvas-solution-tags.ts`, `useDocumentAnnotations.ts`, and the agent YAMLs. All are in the table.
- Fusion host and cluster suffix are built in two places: `utils/fusionUrl.ts` and `canvas-builder/services/canvas-builder.ts` (`generateCanvasLink`, `extractClusterFromUrl`). Both are in the table.
- Batch size 100 appears in four files (`enrichEvidence`, `fetchRelatedInstanceDetails`, `fetchInstanceDetails`, `fileCategory`). All read one `limits.instanceRetrieveBatchSize`.
- Prompt builders: the four `build*Prompt` functions, `buildSourceReferencingBlock`, and `rcaPaiaContext.ts`. `buildEvidenceRetrievalBucketPromptLines` (in the registry) stays in code and is injected as `{{bucketLines}}`.

User-listed files:
- [x] `modules/tools/apps/root_cause_analysis/src/services/views.ts`: Group D
- [x] `modules/tools/apps/root_cause_analysis/app.json` (`application`, `defaultAgentIds`): Group C removes the block
- [x] `modules/tools/apps/work_package_generator` (data model setup): reference only, no changes

## 2.5. Regression Protection
No `REGRESSION_LOCKS.md` found. Behaviours at risk and how they are protected:

- **Rendered prompts must not change.** Before Group F touches any prompt, write golden tests that capture today's output of `buildRcaAnalysisPrompt` (with and without a starting notification, problem description, equipment guidance, and related assets), `buildEvidenceRetrievalPrompt`, `buildLayoutPrompt`, `buildTimeSeriesSelectionPrompt`, and `buildRcaPaiaResourceText` / `buildRcaPaiaVisibleSeedMessage` as inline snapshot strings. Group F must keep them green without editing the expected strings. Note that `buildRcaAnalysisPrompt` drops empty lines (`.filter(line => line !== "")`); the rendered template must go through the same filter.
- **View lookups by space/externalId/version** (`getCanvasDisplayProperties`, `getPreviewDisplayProperties`, `getInstancePreviewConfigForView`) must return the same results for the shipped config. Protected by the existing `cdfViews.test.ts` and `views.test.ts`, which run against the fixture and keep their expected values.
- **DMS filters** built from `assetRelations` (`equals` for single, `containsAny` for list relations) must not change. Protected by the existing `fetchNotificationsForAsset`, `relatedAssets`, and `rcaDataCatalog` tests.
- **Canvas export** (spaces, views, solution tag id, link format). Protected by the existing `canvas-builder`, `populateRcaCanvas`, and `canvas-solution-tags` tests running on the fixture.
- **Agent wiring.** Protected by the new drift test (agent YAML vars equal node vars) and the existing agent service tests, with ids from the fixture.
- **New invariant: no in-code defaults.** `AppConfigGate.test.tsx` checks that children do not render until config loads, and that each error kind shows its setup copy.
- **New invariant: the fixture equals the shipped node.** Protected by `src/app-config/toolkit-drift.test.ts`.
- **Manual (human):** deploy the module to a dev project, open the app in Fusion, run one investigation end to end (intake → data retrieval → analysis → report → canvas export), then delete the node and confirm the setup screen.

## 3. Test plan (failing tests to write first)
### Group A: Toolkit config resources
- [ ] `src/app-config/toolkit-drift.test.ts` — (1) each `data_modeling/*.yaml` contains the fixed identifier from `config-location.ts`; (2) the node has `# rules: ignore[UNRESOLVED-VARIABLE]`; (3) every `{{ rca_* }}` used in the node and agent YAMLs is defined in `default.config.yaml`; (4) the agent YAML tool `dataModels` and example `view_space`/`view_external_id` values use the same variable names as the node's `dataModel.views`. Expected to FAIL (no files).

### Group B: Config loading core
- [ ] `src/app-config/schema.test.ts` — the fixture parses; every issue path is reported at once (missing required view, unknown key inside a section, a non-integer limit, a DMS limit over 1000, a missing required prompt placeholder, an unknown placeholder, `schemaVersion: 2` gives "unsupported version"); optional views may be absent. Expected to FAIL.
- [ ] `src/app-config/AppConfigService.test.ts` — picks the latest `RCAConfig_SOL` version; `schemaMissing` when there is no model or view; `notFound` for a missing node and for 404; `forbidden` for 403; `invalid` when the view properties are missing; `network` otherwise (WPG cases). Expected to FAIL.
- [ ] `load.test.ts`, `prompt-template.test.ts`, `errors.test.ts` — `getAppConfig` throws before install; `resolveAppConfig(override)` prefers the override; tokens are filled and unknown tokens are left alone. Expected to FAIL.

### Group C: Gate and agent ids
- [ ] `src/app-config/useAppConfigLoaderViewModel.test.tsx` — loading, success (installs config), error, retry. Expected to FAIL.
- [ ] `src/app-config/AppConfigGate.test.tsx` — children hidden while loading; setup copy for each error kind names `inst_rca_app_config / rca_config`; Retry calls the loader again. Expected to FAIL.
- [ ] Update agent tests (`agentAvailabilityService`, `evidenceRetrievalAgent`, `openAskAtlasPaia`, `rcaAnalysisAgent`, `agentChat`) so ids come from an injected config with ids that differ from the fixture. Expected to FAIL while `appAgents` still reads `app.json`.

### Group D: Views from config
- [ ] `src/services/views.test.ts` / `cdfViews.test.ts` — add cases with a config whose views point at a different space (`test_space`) and different property names; assert lookups, display properties, asset relations, and search config follow it; optional views absent means no incident/LIMS display. Expected to FAIL (constants).

### Group E: Other deployment values and limits
- [ ] Per file, one test with a non-default config: canvas spaces and views (`canvas-builder` tests), solution tag (`canvas-solution-tags.test.ts`), annotation view and query limit (`useDocumentAnnotations.test.ts`), Fusion host, workspace, and fallback organization (`fusionUrl.test.ts`, `canvas-builder` link test), catalog caps (`rcaDataCatalog.build.test.ts`), search limits, and batch sizes (one test per reader). Expected to FAIL.

### Group F: Prompts from config
- [ ] Golden tests listed in §2.5, written and passing **before** any prompt code changes (they pin today's output).
- [ ] One test per prompt builder with a config whose template is changed (for example the RCA analysis instruction line), asserting the change appears in the rendered prompt. Expected to FAIL.

### Group G: Docs and gate
- [ ] No unit tests. Verify with the §0 `rg` checks and the repo gate.

## 4. Steps
### Group A: Toolkit config resources (~350 lines, mostly YAML)
1. Write the failing drift test from 3.A. Show it red.
2. Create the two spaces, the container, the view, and the data model under `data_modeling/` by copying the WPG files and renaming (`dm_sol_rca_app`, `inst_rca_app_config`, `RCAConfig`, `RCAConfig_SOL`), with the properties from the §1 table. Write a one-line description per property, as WPG does.
3. Before writing `viewMappings`, verify every property name against the CDM/IDM view definitions (`cdf.md` rule): `CogniteAsset`, `CogniteFile`, `CogniteTimeSeries`, `CogniteFileCategory`, `CogniteDiagramAnnotation` (`cdf_cdm`), `CogniteNotification`, `CogniteMaintenanceOrder` (`cdf_idm`). Use the Cognite Docs MCP or a live project. Copy the values that `cdfViews.ts` uses today; do not add or remove properties. If a property in `cdfViews.ts` does not exist on its view, STOP and report it.
4. Write `data_modeling/rca_config.Node.yaml` with the values from `views.ts`, `cdfViews.ts`, `canvas-builder/config.ts`, `canvas-solution-tags.ts`, `useDocumentAnnotations.ts`, `fusionUrl.ts`, `canvas-builder.ts`, the limit constants (§2 Group E), and `app.json` `defaultAgentIds`. `prompts` is filled in Group F; until then use the exact current text with placeholders, or leave Group A's node without `prompts` and add it in Group F (pick one and log it in §5).
5. Add the variables to `default.config.yaml`. Variable names follow `rca_<area>_<field>` (for example `rca_notification_view_space`, `rca_limits_instance_retrieve_batch_size`). Keep the agent id variables as they are and reference them from the node (`agents.dataRetrievalExternalId: "{{ rca_data_retrieval_agent_external_id }}"`).
6. In both agent YAMLs, replace the tool `dataModels` literals (`cdf_cdm`/`CogniteCore`/`v1`, `cdf_idm`/`CogniteProcessIndustries`/`v1`) and the instruction examples' `view_space`, view external ids, and versions inside the filter/sort JSON with the variables. Replace the `root-cause-analysis://rca-draft` literal with `{{ rca_agent_resource_server_uri }}://rca-draft`. Add `# rules: ignore[UNRESOLVED-VARIABLE]` only if the build warns.
7. From the repo root, run `cdf build` for the module against a throwaway config (a `config.dev.yaml` copy outside git, as in the last plan) and inspect the built node: no unresolved `{{ rca_* }}`, valid JSON in every one-line literal.
8. Run the `cdf-naming-check` and `cdf-data-modeling` skills on the new files.

**Verify A:** `cd modules/tools/apps/root_cause_analysis; npx vitest run src/app-config/toolkit-drift.test.ts --silent --reporter=dot; npm run lint; cd ../../../..; python validate_packages.py`

### Group B: Config loading core (~450 lines incl. tests)
1. Add `zod` to `dependencies` (`npm install zod@^4.6.7`; the lockfile should only gain a direct entry).
2. Write the failing tests from 3.B. Show them red.
3. `config-location.ts` (RCA identifiers), `errors.ts` (`AppConfigError` with `issues`), `types.ts` (`AppConfig` = the parsed shape, `ViewKey`, `OptionalViewKey`, `PromptKey`), `schema.ts` (Zod strict objects per section; placeholder rules per prompt from Group F step 2, defined here as constants; limit ranges; `schemaVersion` literal 1 with an "unsupported version" message), `load.ts` and `prompt-template.ts` (copy WPG's).
4. `AppConfigService.ts`: copy WPG's, swapping the identifiers and the error copy. Keep `cdfTaskRunner` out unless the app's `AGENTS.md` §8 rule ("all CDF queries via `cdfTaskRunner`") is checked: wrap both calls in `cdfTaskRunner.schedule` to follow it.
5. Create `src/__mocks__/app-config.fixture.json` (the built node's properties) and install it in `vitest.setup.ts` as WPG does.

**Verify B:** `cd modules/tools/apps/root_cause_analysis; npm run type-check; npm run lint; npx vitest run src/app-config --silent --reporter=dot`

### Group C: Gate and agent ids (~300 lines)
1. Run `rg -n "HOST_APPLICATION_NAME|RCA_AGENT_SERVER_URI|RCA_DRAFT_RESOURCE_URI" src`. If `HOST_APPLICATION_NAME` must equal the app's `externalId` (the host API name) rather than the agent server URI, keep it as a code constant and log that in §5.
2. Write the failing tests from 3.C. Show them red.
3. Add `context.tsx`, `useAppConfigLoaderViewModel.ts` (DI via context, `createDmsAppConfigService(sdk)`), and `AppConfigGate.tsx`. Build the screens with Aura components (`Loader`, `Button`) as the app already does; copy WPG's setup copy with RCA names and the module name `root_cause_analysis`.
4. In `App.tsx`, put `AppConfigGate` directly inside `CogniteSdkProvider`, around `ErrorBoundary` and the providers.
5. Delete `src/config/appAgents.ts`, its test, and `src/config/toolkit-drift.test.ts`. Replace each `appAgents.*Id` with an id from config: an `agentIds` argument filled from `useAppConfig()` in the calling hook, or `resolveAppConfig(override)` in plain service functions (follow what each call site already receives).
6. Make `rcaAgentConstants.ts` export functions of the config. Update the callers.
7. Remove `application` from `app.json`. Update the `agentChat.ts` error message to name the config node.

**Verify C:** `cd modules/tools/apps/root_cause_analysis; npm run type-check; npm run lint; npm test`

### Group D: Views from config (split into D1 and D2 change sets; ~500 lines total)
**D1 — `views.ts` and `cdfViews.ts`**
1. Write the failing tests from 3.D. Show them red.
2. `views.ts`: replace `VIEWS` with `getViews(config = resolveAppConfig())`. Keep `toDmsViewSource` and `getViewPropertyKey` unchanged.
3. `cdfViews.ts`: keep the code-side metadata (labels, icons, storage keys, formatters, `instanceKind`, `entityLabel`) in a `VIEW_UI` record keyed by view key. Export `getViewDefinition(key, config?)` and the existing named helpers as functions (`getNotificationView(config?)`, …) that merge `config.dataModel.views[key]`, `config.viewMappings[key]`, and `VIEW_UI[key]`. Build the lists inside each lookup function. Skip optional views that are not configured. Keep the exported types so callers' type annotations still compile.
4. Run `rg -n "INCIDENT_VIEW|LIMS_SAMPLE_POINT_VIEW|LIMS_RESULT_VIEW|__unused__" src` and confirm that nothing depends on the `__unused__` space value. If something does, STOP and report it.

**D2 — call sites (mechanical)**
5. Update the 36 importers and 12 tests. Hooks and components get the config from `useAppConfig()` and pass it on. Services accept `config?: AppConfig` and use `resolveAppConfig(config)`. No module-level call to a `get*View` function.
6. Run `rg -n --glob "!*.test.*" "cdf_cdm|cdf_idm|__unused__" src` and expect no output.

**Verify D:** `cd modules/tools/apps/root_cause_analysis; npm run type-check; npm run lint; npm test`

### Group E: Other deployment values and limits (~400 lines)
1. Write the failing tests from 3.E. Show them red.
2. Canvas: `canvas-builder/config.ts` builds `CanvasConfig` and the three canvas view ids from `config.canvas`. `DEFAULT_USER_ID` stays a code constant in `canvas-builder/constants.ts` but changes from `"work-package-generator"` to `"root-cause-analysis"` (user decision: RCA's own value, nothing from WPG). Update `canvas-user.test.ts` to assert the fallback is `"root-cause-analysis"` when `profiles.me()` throws; write it red first.
3. Solution tag: `SOLUTION_TAG_VIEW` and `RCA_SOLUTION_TAG` → `config.solutionTag`; the external id stays `rca-troubleshooting-rca`.
4. Diagram annotations: `useDocumentAnnotations.ts` uses `config.dataModel.views.diagramAnnotation` and `config.limits.annotationQueryLimit`.
5. Fusion and cluster: `fusionUrl.ts`, `evidenceFusionUrl.ts`, and `canvas-builder.ts` (`generateCanvasLink`, `extractClusterFromUrl`) use `config.fusion` and `config.cluster`. Add `fallbackOrganization` support to `fusionUrl.ts` (used only when the page is not on the Fusion host); this closes the link gap logged in the 2026-12-01 plan.
6. Limits. Map each constant to one `config.limits` key:
   - `rcaDataCatalog.ts`: `MAX_TIME_SERIES` → `catalogMaxTimeSeries`, `MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES` → `canvasMaxSupplementaryTimeSeries`, `MAX_RCA_CANVAS_FILES` → `canvasMaxFiles`, `MAX_WORK_ORDERS`, `MAX_NOTIFICATIONS`, `MAX_INCIDENTS`, `MAX_RELATED_ASSETS`, `MAX_LIMS_SAMPLE_POINTS`, `MAX_LIMS_RESULTS` → `catalogMax*`
   - `notificationSearch.ts` `NOTIFICATION_SEARCH_LIMIT` → `notificationSearchLimit`; `assetSearch.ts` `ASSET_PREFIX_SEARCH_LIMIT` → `assetPrefixSearchLimit`; `useIntakeEntrySearch.ts` `ASSET_RESULT_LIMIT` → `intakeAssetResultLimit`; `fetchNotificationsForAsset.ts` `MAX_NOTIFICATIONS` → `assetNotificationsMax`
   - `INSTANCE_RETRIEVE_BATCH_SIZE` (3 files) and `CATEGORY_RETRIEVE_BATCH_SIZE` → `instanceRetrieveBatchSize`; `canvas-builder.ts` `UPSERT_BATCH_SIZE` / `DELETE_BATCH_SIZE` → `upsertBatchSize` / `deleteBatchSize`
   - `timeSeriesDatapoints.ts` `MAX_DATAPOINTS_LIMIT` → `datapointsLimit`; `useDocumentAnnotations.ts` `QUERY_LIMIT` → `annotationQueryLimit`; both `MAX_RCA_TEXT_CHARS` → `maxPromptReportChars`
   Keep the others in code (UI, cache, retry, and debounce values; see §6).
7. Run the §0 `rg` hygiene check and expect no output.

**Verify E:** `cd modules/tools/apps/root_cause_analysis; npm run type-check; npm run lint; npm test`

### Group F: Prompts from config (~450 lines; JSON in the node is long but mechanical)
1. Write the golden tests (§2.5) against the current code and show them **green**. They are the safety net, not red tests.
2. Define the template keys and their required (R) and optional (O) placeholders in `schema.ts`:
   - `rcaAnalysis`: R `assetSpace`, `assetExternalId`, `equipmentClassInstruction`, `sourceReferencing`, `evidenceSections`; O `assetNameLine`, `startingNotificationBlock`, `problemBlock`, `profileBlock`, `relatedAssetsSection`
   - `rcaAnalysisEquipmentClassSuggested`: R `classLabel`, `classKey`
   - `rcaAnalysisEquipmentClassUnknown`: none
   - `rcaAnalysisSourceReferencing`: R `sourceRefLinkExamples`
   - `evidenceRetrieval`: R `assetSpace`, `assetExternalId`, `bucketLines`, `jsonKeys`; O `problemDescriptionLine`
   - `canvasLayout`: R `jsonSchema`, `rcaText`, `catalogText`
   - `timeSeriesSelection`: R `jsonSchema`, `maxSelections`, `rcaText`, `candidatesJson` (confirm against the full function and add any other computed value)
   - `askAtlasContextPrefix`, `askAtlasContextSuffix`, `askAtlasSeedMessage`: none
   If the real code has a computed value this list misses, add it and log it in §5. Do not move computed text into a template.
3. Write the failing tests from 3.F (changed template appears in output). Show them red.
4. Move the instruction text into the fixture and the node's `prompts` JSON. Rewrite the builders to compute the dynamic blocks, then call `renderPromptTemplate`. `buildRcaAnalysisPrompt` must split the rendered text into lines and apply the same empty-line filter as today. The two JSON schemas stay as code constants and are passed as `jsonSchema`.
5. Keep the golden tests unchanged and green. If one fails, fix the template or builder, never the expected string. If exact equality is impossible, STOP and report it.

**Verify F:** `cd modules/tools/apps/root_cause_analysis; npm run type-check; npm run lint; npm test; npx vitest run src/app-config/toolkit-drift.test.ts --silent --reporter=dot`

### Group G: Docs and repo gate (ai-agent-coding-workflow §6–§7)
1. `README.md`: add the config node to Module Components (resources table: two spaces, container, view, data model, node, plus the two agents), Deployment (the variables table; access: app users need `dataModels:read` on `dm_sol_rca_app` and `dataModelInstances:read` on `inst_rca_app_config`, config editors need `dataModelInstances:write` on `inst_rca_app_config`; "editing the node": what can change without a rebuild, when to bump `rca_config_version`), and Support (one row per setup-screen error). Note the Zod validator and the "config holds data, code keeps behaviour" rule under Module Structure.
2. Update `PRD.md`, the matching `specs/*/spec.md`, and the app `AGENTS.md` as listed in §2.
3. At the repo root: `uv sync --group dev; ruff check .; ruff format --check .; pyright; uv run pytest; python validate_packages.py; python build_packages.py`. Confirm `root_cause_analysis/data_modeling/` is in the archive, then delete the local `packages.zip`.
4. In the app folder: `npm run type-check; npm run lint; npm run lint:aura; npm run format:check; npm test; npm run test:coverage; npm run build`. Branch coverage must not drop below the value recorded at the end of the 2026-12-01 plan.
5. Run `cog-vd-audit` and `cdf-naming-check`. Do the style-guide sweep and an independent read-only review. Stage the work and write the PR text (`feat(root_cause_analysis): read configuration from a CDF config node`), with the manual check from §2.5 listed for the human. STOP.

**Verify G:** every command above is green; the report gives counts.

## 5. Deviations (log during execution)

### Freshness check and user decisions (2026-12-02)
- Prerequisite plan 2026-12-01 is still `active` (branch coverage 72.37% vs 80%; manual smoke test not done). User decision: proceed anyway. Coverage floor for Group G = 72.37% (last recorded value), not 80%.
- User approved adding to §2: `rcaAgentResources.ts`, `registerRcaAgentServer.ts` (+ tests) (importers of `RCA_AGENT_SERVER_URI` / `RCA_DRAFT_RESOURCE_URI`); exporting `buildLayoutPrompt` and `buildSourceReferencingBlock` for golden tests.
- `useHostApp.ts` does not use `RCA_AGENT_SERVER_URI`; `HOST_APPLICATION_NAME` is already `"root-cause-analysis"`, stays a code constant (Group C step 1).
- `canvas-builder.ts:525` hard-codes fallback organization `"cognite"`; Group E replaces it with `config.fusion.fallbackOrganization` (empty = no link).
- Agent YAMLs contain ~30 `cdf_cdm`/`cdf_idm` literals incl. `"CogniteFile/v1"` strings, so view external id and version need separate `rca_*` variables.
- §7 Q2 answered: accept (setup screen until redeploy; state it in the PR text).

### Group A (done, staged)
- Red: `toolkit-drift.test.ts` failed to import the missing `data_modeling/*.yaml`. Green: 19 tests pass.
- Step 4 choice: the node has **no `prompts` property yet**; Group F adds it (the container and view already define it as non-nullable, so do not deploy between A and F).
- The drift test inlines the fixed identifiers (`LOCATION`) because `config-location.ts` is a Group B file; Group B must replace the constant with an import from `config-location.ts`, and add the fixture-vs-node checks.
- Test refinement: agent `dataModels` take the view `externalId` variable only (space and version come from the data model entry); the data retrieval examples use space, external id, and version variables. The drift test asserts exactly that.
- Step 3 property check: `CogniteNotification` `asset`, `startTime`, `endTime`, `scheduledStartTime`, `name`, `description` confirmed in the Cognite docs (IDM + CogniteSchedulable/Describable); the CDM property names for asset, file, time series, work order are copied unchanged from `cdfViews.ts` (no properties added or removed). `CogniteDiagramAnnotation` is only mapped as a view ref (property names stay in `useDocumentAnnotations.ts`, per Group E).
- Step 7: `cdf build` (Toolkit 0.9.37, throwaway project in the temp dir, variables copied from `default.config.yaml`) built 8 resources, no unresolved variables, ints stay ints, `fallbackOrganization: ''`. Only 4 `UNVERIFIED-REFERENCED-RESOURCE` warnings (no credentials). Note: Toolkit did not read `default.config.yaml` in that layout; variables went in `config.dev.yaml`.
- `default.config.yaml` also gets a `rca_agent_resource_server_uri` variable, used by the node and the analysis agent text.
- Group B (done; left unstaged, because the user asked to continue without committing and the index holds Group A): `zod ^4.6.7` added as a direct dependency (lockfile gained only the direct entry). Red: 5 suites failed on missing modules. Green: `src/app-config` 6 files / 59 tests; full `npm test` 170 files / 1007 tests; lint exit 0 (same 20 warnings); type-check exit 0.
  - `schema.ts` makes `prompts` **optional for now** (the node and fixture have none until Group F). Group F must make it required and add the prompts to the fixture and node.
  - `AppConfigService` takes a narrow `AppConfigClient` (the slice of `CogniteClient` it uses; `CogniteClient` satisfies it) so the tests need no `as unknown` casts. CDF calls go through `cdfTaskRunner.schedule`.
  - The drift test now imports `RCA_CONFIG_LOCATION` and also checks fixture-vs-node (`viewMappings`, `cluster`), fixture views/limits/agents vs `default.config.yaml`, and that the fixture validates.
  - `vitest.setup.ts` installs the fixture for all tests.
- Group C (done; unstaged): Red: 12 failed files / 13 failed tests. Green: full `npm test` 172 files / 1026 tests; lint exit 0 (same 20 warnings); type-check exit 0.
  - `src/__mocks__/app-config.ts` (`createMockAppConfig`) added as a shared test helper; `context.tsx`, `useAppConfigLoaderViewModel.ts`, `AppConfigGate.tsx`, `index.ts` added in `src/app-config/`.
  - Outside §2 (approved): `rcaAgentResources.ts`, `registerRcaAgentServer.ts` and their tests now call `getRcaDraftResourceUri()` / `getRcaAgentServerUri()`.
  - The `{ kind: "config" }` member of `AgentAvailabilityIssue` and the `case "config"` in `AgentAvailabilityAlert.tsx` are now dead (nothing produces them; the gate covers config errors). Left in place because the alert is outside §2; remove in a follow-up (§6).
  - `HOST_APPLICATION_NAME` stays a code constant (it already equals `"root-cause-analysis"`; it is not read from `app.json`).
  - `App.test.tsx` mocks `AppConfigGate` (as it already does `AgentAvailabilityGate`); the gate has its own tests.
  - Incident: I overwrote the existing `evidenceRetrievalAgent.test.ts` while adding a test. Restored from HEAD with `git checkout` and re-appended my test; the original 3 cases are intact.
- Group D (done; unstaged). D1 files: `services/views.ts`, `services/cdfViews.ts` and their two tests (red: both suites failed on missing exports). D2: every other file. Green: full `npm test` 172 files / 1041 tests; lint exit 0 (same 20 warnings); type-check exit 0. `rg "cdf_cdm|cdf_idm|__unused__" src` (non-test) now only finds `useDocumentAnnotations.ts` (`CDM_SPACE`), which is Group E.
  - D2 was smaller than planned: only 12 non-test files used the removed constants (no non-test file used `VIEWS`), plus 14 test files.
  - Services call the getters with no argument (`getFileView()`), which reads the installed config. I did **not** thread a `config?: AppConfig` parameter through every service or pass `useAppConfig()` from hooks; the loaded config is the same object either way, and the getters take `config?` for tests. Threading it would touch about 40 more signatures.
  - `DEFAULT_CANVAS_CONFIG` in `canvas-builder/config.ts` keeps its shape but `assetView` / `resourceViews` are now getters over `getViews()` so nothing reads the config at import time. Group E replaces this with `config.canvas`.
  - The shipped node omits incident and LIMS views. Behaviour change: `getIntakeSelectionKinds()` now returns `["notification","asset"]` (the old `INTAKE_SELECTION_KINDS` also listed `incident`, but intake search never produced incident results, so the UI is unchanged); the layout resolver drops incident/LIMS items with a warning, the primary section skips incident cards, and the LIMS section returns empty, instead of emitting cards that pointed at the `__unused__` space. `getIntakeSelectionConfig("incident")` still works from code-side metadata.
  - `CdfViewDefinition.instanceKind` and the `InstanceKind` / `InstancePreviewViewKind` types are now explicit unions instead of derived from the constants. `RELATED_ASSET_VIEWS` became `getRelatedAssetViews()`; `ASSET_SEARCH_VIEWS` became `getAssetSearchViews()`.
  - Tests that need incident/LIMS views use `createMockAppConfigWithOptionalViews()` (new, in `src/__mocks__/app-config.ts`) and restore the fixture afterwards. Identity assertions (`toBe`) on view objects became `toEqual` because the getters build a new object per call.
- Group E (done; unstaged). Red: canvas config/solution tag/user id (3 suites), fusion and cluster (5 tests), annotations (1), limits (7). Green: full `npm test` 172 files / 1056 tests (after correcting one wrong expectation in my own datapoints test: 10 h / limit 10 is `60m`, not `1h`); lint exit 0 (same 20 warnings); type-check exit 0. The §0 hygiene `rg` returns nothing for `src` excluding tests, `src/app-config/**`, `src/__mocks__/**` and `src/test/**` (the last is `createMockCogniteClient.ts`, a test helper whose fake base URL `https://api.cognitedata.com` is not shipped config).
  - Canvas: `DEFAULT_CANVAS_CONFIG` / `CANVAS_VIEW_ID` / `CANVAS_INSTANCE_VIEW_ID` / `CANVAS_ANNOTATION_VIEW_ID` became `getCanvasConfig(config?)` / `getCanvasViewId` / `getCanvasInstanceViewId` / `getCanvasAnnotationViewId`; the container ids are the canvas view external ids. `SOLUTION_TAG_VIEW` / `RCA_SOLUTION_TAG` became `getSolutionTagView` / `getRcaSolutionTag`. `DEFAULT_USER_ID` is `"root-cause-analysis"`. `index.ts` exports `getCanvasConfig` instead of `DEFAULT_CANVAS_CONFIG`.
  - Fusion: `fusionUrl.ts` takes `config?` in its options; host suffix, search workspace and `fallbackOrganization` (used only when neither the Fusion page nor the options give an org) come from `config.fusion`. `generateCanvasLink` / `extractClusterFromUrl` take a trailing `config?` and use `fusion.hostSuffix`, `fusion.canvasWorkspace`, `cluster.apiHostSuffix` and `cluster.hostAliases`. I also removed the stale literal `\n` text from the `fusionUrl.ts` header comment while rewriting it.
  - Not changed (logged as the user approved): `resolveCanvasFusionLink` still falls back to organization `"cognite"` and cluster `"westeurope-1"` when the CDF project lookup fails. Neither value matches the §0 hygiene pattern. See §6.
  - Limits: the exported constants `MAX_RCA_CANVAS_FILES`, `MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES`, `NOTIFICATION_SEARCH_LIMIT`, `ASSET_PREFIX_SEARCH_LIMIT`, `MAX_DATAPOINTS_LIMIT` are removed. Readers call `resolveAppConfig().limits.<key>`; `buildRcaDataCatalog` and `buildRcaCanvasFileLimitWarning` also take a trailing `config?`. The two `MAX_RCA_TEXT_CHARS` copies read `maxPromptReportChars`.
  - Tests with a non-default config: `config.test.ts`, `canvas-solution-tags.test.ts`, `canvas-user.test.ts`, `fusionUrl.test.ts`, `canvas-builder.test.ts` (link and cluster), `useDocumentAnnotations.test.ts`, `rcaDataCatalog.test.ts`, `notificationSearch.test.ts`, `assetSearch.test.ts`, `fetchNotificationsForAsset.test.ts`, `timeSeriesDatapoints.test.ts`, `fetchInstanceDetails.test.ts`. Gaps (code reads the limit; no dedicated test): `intakeAssetResultLimit`, `upsertBatchSize` / `deleteBatchSize`, the batch size in `enrichEvidence`, `fetchRelatedInstanceDetails` and `fileCategory`, and `maxPromptReportChars`/`canvasMaxSupplementaryTimeSeries` in the two LLM prompt builders (Group F tests cover the prompt builders).
- Group F (prompts): golden tests (`prompts.golden.test.ts`, inline snapshots) were captured against the old builders and passed green BEFORE any prompt code changed; they are unchanged and still green after the migration. `buildLayoutPrompt` and `buildSourceReferencingBlock` are now exported (approved). Red tests (`prompts.config.test.ts`, 7/7 failed first) then pass per builder. Deviations:
  - `timeSeriesSelection` needs an extra required placeholder `{{candidateCount}}` (the "N total" heading uses `catalog.timeSeries.length`); `{{maxSelections}}` covers both uses of the cap. Added to `PROMPT_PLACEHOLDERS`.
  - `buildRcaAnalysisPrompt` renders the template line by line (`renderPromptLines`) instead of rendering then filtering, so blank lines embedded in user text (problem description) survive exactly as before. Our own template-derived blocks are blank-line filtered with `joinLines`. Template blank lines are dropped, so the shipped `rcaAnalysis` template has none.
  - `buildEvidenceRetrievalPrompt` is not blank-line filtered today, so `{{problemDescriptionLine}}` sits on the blank line before the instructions and its value carries a trailing `\n` (empty when no description).
  - `askAtlasContextPrefix` and `askAtlasContextSuffix` no longer carry the trailing and leading `\n`; the builder joins prefix, report and suffix with `\n` (same output). The exported `RCA_PAIA_*` constants were removed; `rcaPaiaContext.test.ts` reads the fixture instead.
  - Node prompts are one-line JSON-quoted strings (YAML double-quoted), pinned to the fixture by regex in `toolkit-drift.test.ts` (no YAML parser dependency added).
  - `prompts` is now required in `schema.ts`; new schema test for the missing section.
  - `cdf build` (throwaway project in the temp dir) built 8 resources; every `{{token}}` in the prompts survived Toolkit variable substitution.
  - Pre-existing, left unchanged (golden pins it): `LAYOUT_JSON_SCHEMA` has a missing comma after `textOnlyEvidence`. Logged for §6.
  - Verify: type-check exit 0; lint exit 0 (20 baseline warnings + 1 info); 174 files / 1085 tests pass; drift test 43 pass.
- Group F (prompts): golden tests (`prompts.golden.test.ts`, inline snapshots) were captured against the old builders and passed green BEFORE any prompt code changed; they are unchanged and still green after the migration. `buildLayoutPrompt` and `buildSourceReferencingBlock` are now exported (approved). Red tests (`prompts.config.test.ts`, 7/7 failed first) then pass per builder. Deviations:
  - `timeSeriesSelection` needs an extra required placeholder `{{candidateCount}}` (the "N total" heading uses `catalog.timeSeries.length`); `{{maxSelections}}` covers both uses of the cap. Added to `PROMPT_PLACEHOLDERS`.
  - `buildRcaAnalysisPrompt` renders the template line by line (`renderPromptLines`) instead of rendering then filtering, so blank lines embedded in user text (problem description) survive exactly as before. Our own template-derived blocks are blank-line filtered with `joinLines`. Template blank lines are dropped, so the shipped `rcaAnalysis` template has none.
  - `buildEvidenceRetrievalPrompt` is not blank-line filtered today, so `{{problemDescriptionLine}}` sits on the blank line before the instructions and its value carries a trailing `\n` (empty when no description).
  - `askAtlasContextPrefix` and `askAtlasContextSuffix` no longer carry the trailing and leading `\n`; the builder joins prefix, report and suffix with `\n` (same output). The exported `RCA_PAIA_*` constants were removed; `rcaPaiaContext.test.ts` reads the fixture instead.
  - Node prompts are one-line JSON-quoted strings (YAML double-quoted), pinned to the fixture by regex in `toolkit-drift.test.ts` (no YAML parser dependency added).
  - `prompts` is now required in `schema.ts`; new schema test for the missing section.
  - `cdf build` (throwaway project in the temp dir) built 8 resources; every `{{token}}` in the prompts survived Toolkit variable substitution.
  - Pre-existing, left unchanged (golden pins it): `LAYOUT_JSON_SCHEMA` has a missing comma after `textOnlyEvidence`. Logged for §6.
  - Verify: type-check exit 0; lint exit 0 (20 baseline warnings + 1 info); 174 files / 1085 tests pass; drift test 43 pass.
- Step 8: `cdf-naming-check`, `cdf-data-modeling`, and `cog-vd-audit` executed in Group G (`AUDIT_REPORT.md` generated locally and git-ignored: 29 pass, 2 intentional WPG-parity warnings, 0 failures).
- Group G (done; staged in index, PR intentionally skipped per user instruction):
  - Updated `README.md`, `PRD.md`, `AGENTS.md`, `App-Brief.md`, `specs/001..007/spec.md`, `modules/README.md`, and deleted `SETUP-INSTRUCTIONS.md`; replaced remaining `SETUP-INSTRUCTIONS.md` hints in `agentChat.ts` and `agentAvailabilityService.ts` (red → green tests).
  - Closed Group E batch-limit test gaps (`upsertBatchSize`, `deleteBatchSize`, `instanceRetrieveBatchSize` in `enrichEvidence`, `fetchRelatedInstanceDetails`, and `fileCategory`) and brought Vitest coverage above the 80/80 threshold (`npm run test:coverage` exits 0).
  - Addressed independent style-guide review findings: removed residual `KAES`/`PBF` customer acronyms; tightened `schema.ts` (`schemaVersion` missing/type errors report `invalid` rather than `unsupportedVersion`; prompt placeholder check catches malformed `{{ ... }}` tokens); added `staleTime: Number.POSITIVE_INFINITY` and loaded-config preservation on refetch errors in `useAppConfigLoaderViewModel.ts`; added parent-frame (`document.referrer` / `ancestorOrigins`) resolution and `options.config` file-view fallback in `fusionUrl.ts`.

## 6. Not addressed
- The fallback canvas author (`DEFAULT_USER_ID`): stays in RCA code with an RCA value (user decision).
- Branding (`src/config/branding.ts`), UI copy, icons, canvas styling and layout pixels, local storage and IndexedDB names, debounce, cache, and retry values: they stay in code (user decision, group 3).
- The evidence registry in `dataRetrievalTypes.ts` (tab labels, `rcaPrompt.sectionLabel`, `sourceRefLinkLabel`, `sourceRefDisplayHint`, `RELATED_ENTITIES_AGENT_DEF.promptLine`). These short prompt fragments are coupled to source-ref parsing and the evidence types, so they stay in code and are injected into the templates as computed blocks.
- The ISO 14224 reference data and `CAUSE_MAP_KEYWORDS` (domain reference data, not deployment config).
- Agent `instructions` text in the agent YAMLs stays literal (already Toolkit-managed). Only the view and data model references become variables.
- Injecting configured view refs into agent prompts at runtime (the user chose Toolkit variables instead).
- A UI for editing the config node. Customers edit it through Toolkit or the Fusion data model UI, as with WPG.
- Sharing one `app-config` implementation between WPG and RCA.

## 7. Open questions
1. ~~Branch~~ — answered 2026-12-02: stay on `rca-templated-app`. Each group (A–G, D1/D2 separately) is still its own change set so the human can split commits or PRs.
2. **Existing deployments.** Projects that run the app today without this module's new resources will see the setup screen until the module is redeployed. Proposed: accept it (no in-code defaults, WPG parity) and say so in the PR text. Confirm before Group C.
3. ~~Canvas fallback author~~ — answered 2026-12-02: not in the config node. Keep it in RCA code as `DEFAULT_USER_ID = "root-cause-analysis"`; do not use the WPG value (Group E step 2).

## 8. Execution prompt
Paste this into the executing session:

```
Execute the plan at ./plans/active/2026-12-02_add-rca-config-node.md.

1. First, check the plan's freshness against the current code: open every file in section 2 and
   list any steps that are stale, already done, or no longer match the code. Report this list
   before changing anything. Confirm the section 7 open questions with the user before the group
   each one blocks.
2. Then execute group by group using superpowers:test-driven-development: write the group's
   failing tests first and show the red test output, then implement until green. (Group F's golden
   tests are the exception: they pin current behaviour and must be green before the change.)
3. After each group, run that group's Verify command (typecheck + lint + related tests) and show
   the output. Do not start the next group until it passes.
4. If a step turns out to be wrong once you see the real code, STOP and report it. Do not
   improvise a different approach. Log it in section 5 (Deviations).
5. No `as any` / `as unknown` / `# type: ignore` workarounds. Never weaken lint rules or skip tests.
6. Stay within the files listed in section 2. Anything else goes in section 6 (Not addressed).
7. Re-read the plan file at each group boundary; the user may have edited it mid-execution.
8. Follow .claude/skills/ai-agent-coding-workflow/SKILL.md: never commit, push, or merge. Stage
   each group (D1 and D2 separately) as its own change set and stop for a human to commit.
9. When all groups pass, run superpowers:verification-before-completion and show the evidence.
```
