# Feature Specification: Work Order Classifier

**App**: Work Order Classifier (`work-order-classifier`)  
**Status**: Current product  
**Related**: [PRD.md](./PRD.md) (goals, non-goals, success metrics), [README.md](./README.md#deployment) (deploy and CDF prerequisites), [App-Brief.md](./App-Brief.md)

This file is the source of truth for **user-visible behavior**. Update it when the classifier workflow, CDF reads/writes, configuration, or AI agent behavior changes. Implementation details live in code; product intent and constraints live here.

---

## Overview

The Work Order Classifier is an AI-assisted Cognite Fusion (Flows) app that assigns an ISO 14224-style failure mode to a work order. The user supplies work-order text, looks one up by ID, or fetches a recent batch, reviews the agent’s suggested failure mode and reasoning, then optionally writes the failure-mode external ID back to CDF.

Without the app, reliability engineers tag unstructured work-order descriptions by hand. The app replaces that with a supervised loop: fetch → classify → review → write back. A human confirms before any write-back.

No custom data model is required. The default reads `cdf_cdm` / `CogniteCore` / `v1` (`CogniteActivity`). Admins can point the app at another DMS view from Configuration.

---

## Personas

- **Reliability engineer** — classifies work orders at a desk in Fusion and builds evaluation sets to measure accuracy.
- **Operations analyst** — looks up a single work order and reviews the suggestion before write-back.
- **Admin** — configures the data model, asset classes, failure-mode taxonomy, queries, and the model and runtime of the helper agent.

Users know work-order language (IDs, descriptions, asset classes). They do not need to call CDF APIs or edit agent instructions.

---

## Out of scope

- Creating, editing, or deleting work orders (read, plus a single-property classification write-back).
- Bulk write-back of many work orders in one action. Each result is reviewed and saved on its own.
- Training or fine-tuning the model. The app calls an existing CDF AI agent.
- Provisioning CDM or customer data models in the tenant.
- A numeric confidence score. The agent returns a failure-mode external ID and reasoning.
- Creating or deleting the helper agent. The Toolkit module deploys it; the app only looks it up and can update its model and runtime.
- Choosing a different agent external ID from the UI. Runtime always uses `{project}_{suffix}`, where the suffix is the `woc_agent_external_id_suffix` Toolkit variable. Config files from older versions may still contain `selected_agent`; it is ignored.

---

## User scenarios and testing

### User Story 1 — Classify typed work-order text (Priority: P1)

As a reliability engineer, I want to paste a work order and an asset class and get a suggested failure mode, so I can tag it without starting from a blank taxonomy.

**Independent test**: On Classifier → Enter text, type text, pick an asset class, click Classify (or Ctrl/Cmd+Enter). Results show a failure-mode name and explanation.

**Acceptance scenarios**:

1. **Given** non-empty text and at least one failure mode after asset-class filtering, **When** I classify, **Then** the app sends the work-order text and the filtered modes to the helper agent and shows the matched failure-mode name and reasoning.
2. **Given** asset class **Unknown** (or unspecified, `unspecified`, or `error`), **When** I classify, **Then** every configured failure mode is sent to the agent.
3. **Given** a named asset class, **When** I classify, **Then** only modes whose `relevant_asset_classes` match that name (case-insensitive), plus modes with an empty class list, are sent.
4. **Given** empty text, or a class that leaves zero failure modes, **When** I am on Enter text, **Then** Classify stays unavailable.
5. **Given** a successful manual classification, **When** I view results, **Then** write-back and eval-set actions stay hidden because there is no CDF work-order instance.

### User Story 2 — Look up a work order by ID (Priority: P1)

As an analyst, I want to fetch one work order by ID, so classification uses the instance stored in CDF.

**Independent test**: Enter an ID, Fetch, confirm the details panel, then Classify.

**Acceptance scenarios**:

1. **Given** Lookup by ID, **When** I enter an ID and Fetch (or press Enter), **Then** the app searches the configured lookup fields (default `externalId`) on the configured work-order view and instance space.
2. **Given** a match, **When** the details panel loads, **Then** I see the combined text fields and the resolved asset class, and I can Classify from that panel.
3. **Given** no match or a CDF error, **When** Fetch finishes, **Then** I see an error and no classification runs.

### User Story 3 — Fetch recent work orders (Priority: P1)

As a reliability engineer, I want a recent list filtered by asset class, so I can classify several work orders one at a time.

**Independent test**: Set a count, optionally pick asset classes, Fetch Recent, then Classify one row.

**Acceptance scenarios**:

1. **Given** Recent, **When** I set **Number to show** (1 up to the configured page limit, default 1000; the default value is 100) and Fetch Recent, **Then** the app queries the work-order view (newest first, scoped to instances that have data in that view) and shows a scrollable table with text preview, asset-class badge, and a per-row Classify action.
2. **Given** one or more asset classes selected, **When** I fetch, **Then** the app keeps only work orders whose resolved asset class matches the selection. A single-segment path is filtered in DMS. A multi-segment path through array relations (for example `CogniteActivity.assets`) is resolved through the configured related views and filtered client-side over at most 20 pages, because DMS `nested` filters do not support array direct relations. If no related views are configured for a multi-segment path, the filter is skipped and a warning is logged.
3. **Given** a row, **When** I click Classify, **Then** that row’s text and asset class follow the same classification path as lookup.

### User Story 4 — Review the suggestion before write-back (Priority: P1)

As an analyst, I want to see the failure mode, the reasoning, and how the taxonomy was filtered, so I can reject a bad suggestion.

**Independent test**: Classify a CDF work order and read the results card before saving.

**Acceptance scenarios**:

1. **Given** a parsed agent response whose `failure_mode_external_id` matches a configured mode, **When** results render, **Then** I see the mode name, the reasoning, and (when filtering applied) a collapsible line with filtered count, total count, and the asset class used.
2. **Given** the agent returns no JSON, an unknown ID, or no `failure_mode_external_id`, **When** results render, **Then** I see an error alert and no write-back.
3. **Given** a CDF-fetched work order, a matched failure mode, an active CDF session, and a configured write-back field, **When** I click **Save classification to CDF**, **Then** a confirmation dialog names the failure mode, the target field, and the work-order ID, and warns that the write may affect downstream processes.
4. **Given** I confirm, **When** upsert succeeds, **Then** the failure-mode external ID is written to that single property and I see a success message. Cancel writes nothing.
5. **Given** the write-back field is empty, **When** results render, **Then** the save action is hidden.

### User Story 5 — Build an evaluation set (Priority: P2)

As a reliability engineer, I want to keep accepted classifications as a YAML eval set, so I can measure agent accuracy offline.

**Independent test**: Classify a CDF work order, Add to eval set, then Download eval set YAML.

**Acceptance scenarios**:

1. **Given** a classified CDF work order that is not already in the set, **When** I click **Add to eval set**, **Then** the app stores the agent input message, expected result, and agent metadata in a YAML file in CDF Files and shows the updated test count.
2. **Given** that work order is already in the set, **When** I view results, **Then** the add action is disabled and explains that it is already included.
3. **Given** an eval set, **When** I click **Download eval set YAML**, **Then** the browser downloads `work_order_classifier_eval_set.yaml`.

### User Story 6 — Configure taxonomy and data access (Priority: P1)

As an admin, I want to set the data model, work-order view settings, asset classes, and failure modes in the app, so every user classifies against the same taxonomy.

**Independent test**: Change a setting, Save to Cognite, reload, Load from Cognite, and confirm the value returns.

**Acceptance scenarios**:

1. **Given** Configuration, **When** I open it on desktop, **Then** an always-visible sidebar lists General, Work orders, Asset classes, Failure modes, and AI Agent (in that order).
2. **Given** General, **When** I set model space and model version, **Then** later reads and write-back use that view identity.
3. **Given** Work Orders, **When** I set instance space, view, asset-class path, text fields, lookup fields, and write-back field, **Then** fetch, classification text, lookup, and write-back use those values. An empty write-back field disables write-back.
4. **Given** Work Orders, **When** I edit the asset-class path (comma- or dot-separated) and **Related views** (`space:externalId/version`, one per intermediate segment), **Then** recent fetch resolves the asset class through those views.
5. **Given** Asset Classes or Failure Modes, **When** I create, edit, or delete a row, **Then** the in-memory config updates. A failure mode with no relevant asset classes applies to every class. Name is required; failure-mode description is required because the agent matches on it.
6. **Given** edited settings, **When** I stay in the session, **Then** they persist in localStorage. **Save to Cognite** uploads the shared file. **Load from Cognite** replaces local settings. **Import file** / **Export config** round-trip `work_order_config.json`. **Reset to defaults** asks for confirmation, then reloads the shared file from CDF, or uses the sample config from the Toolkit node when there is none.

### User Story 7 — Agent comes from the Toolkit module (Priority: P1)

As an admin, I want the app to use the helper agent that the Toolkit module deploys, and to see clearly when it is missing, so classification works after deployment.

**Independent test**: Open the app after `cdf deploy`. Configuration → Agent shows **Agent ready** and live agent details. Open it in a project without the agent and it shows **Setup failed**.

**Acceptance scenarios**:

1. **Given** startup, **When** `{project}_{suffix}` exists, **Then** the startup log says **Agent ready** and shows the agent external ID. The app never creates the agent.
2. **Given** startup, **When** the agent is missing or cannot be read, **Then** the log says **Setup failed** with the reason, a **Retry setup** button, and the classifier page shows an **AI agent unavailable** banner that can be retried or dismissed.
3. **Given** Configuration → Agent, **When** I choose **Update model and runtime**, pick a model and a stable or preview runtime version, and save, **Then** the deployed agent is updated in place (instructions and other fields are kept). A later `cdf deploy` overwrites the change. There is no delete action.

### User Story 8 — Run inside Fusion (Priority: P1)

As a user, I want the app to authenticate through Fusion and use the current CDF project.

**Independent test**: Open the app in Fusion. After auth, Classifier renders and CDF calls use that project. A dark/light toggle in the navigation bar changes theme without changing data.

---

## Edge cases

- Asset class does not match any scoped failure mode — the filtered list is empty. Manual Classify stays unavailable. A fetched work order sent with an empty list cannot produce a matched mode.
- Agent returns extra prose around one JSON object — the first balanced `{...}` is parsed.
- Agent returns an ID that is not in the configured taxonomy — results show an error and write-back stays unavailable.
- Work order has no resolvable asset class — treated as unknown and all failure modes are candidates.
- Multi-segment asset-class path — intermediate views come from `path_to_asset_class_related_views` (one view per segment except the last). A wrong path yields no class.
- No local settings and no shared config file in CDF — startup uses the sample config from the Toolkit node. That sample is a generic starting template pending SME review, with an empty work-order instance space and write-back field, and must be adapted before production use.
- Shared config file cannot be read (for example invalid JSON) — the app keeps empty default settings, shows a notice, and does not apply the sample, so a later save cannot overwrite real settings.
- Reload — local config survives in localStorage. In-progress classification results do not. The eval set and shared config survive in CDF Files.
- Write-back permission denied — the dialog closes into an error and the user can retry. Nothing is written on cancel.
- Same work order added to the eval set twice — the second add is blocked.

---

## Functional requirements

- **FR-001**: Authenticate through the Fusion / `@cognite/app-sdk` host. Do not ask the user to paste a CDF token.
- **FR-002**: Provide three classifier inputs: free text plus asset class, lookup by configured fields, and a recent query (1 up to the page limit, default 1000 rows, optional asset-class filter).
- **FR-003**: Build classification text by joining the configured work-order text fields.
- **FR-004**: Filter failure modes by asset class before the agent call. Unknown, blank, `unspecified`, and `error` send the full list. A mode with no `relevant_asset_classes` is always included.
- **FR-005**: Call the project helper agent once per classification (request/response, not a streamed token UI) with work-order text and the filtered modes (name, external ID, description).
- **FR-006**: Require the agent to return JSON with `failure_mode_external_id` and `reasoning`. Resolve the ID against the configured taxonomy before showing a success result.
- **FR-007**: Show loading and error states for fetch, classification, write-back, config sync, and eval-set updates.
- **FR-008**: Write back only after explicit confirmation, and only the failure-mode external ID into `work_order_classification_field` on that node. Skip write-back when the field is unset or the source was manual text.
- **FR-009**: Let the user append a classified CDF work order to the project eval-set YAML and download it.
- **FR-010**: Let an admin edit data-model identity, work-order view settings, asset classes, and failure modes without hand-editing JSON, and share that config through CDF Files.
- **FR-011**: On startup, look up the Toolkit-deployed helper agent and show its status. Do not create it. The only agent action is **Update model and runtime**.

---

## CDF data

### Views read and written

| View | Default space / version | Purpose |
|------|-------------------------|---------|
| `CogniteActivity` (configurable) | `cdf_cdm` / `v1` via `model_space`, `work_order_view_external_id`, `model_version` | Work-order search, recent query, and classification write-back |
| Related views on the asset-class path | From `path_to_asset_class_related_views` (default `CogniteAsset`, `CogniteAssetClass`) | Resolve asset class when the path traverses relations |

The work-order view external ID, instance space, text fields, lookup fields, and write-back property are configuration, not hardcoded. The sample and the empty-config defaults live on the toolkit config node. Editing them means redeploying that module.

### Files

| External ID | Purpose |
|-------------|---------|
| `work_order_config_{project}` | Shared configuration JSON. `{project}` is lowercased; hyphens and spaces become underscores. |
| `{project}_work_order_classifier_eval_set` | Evaluation dataset YAML. Same project normalization. |

### AI

| Item | Convention |
|------|------------|
| Agent external ID | `{cdfProject}_work_order_classifier_helper_agent` (hyphens in the project name kept) |
| Ensure exists | Lookup on startup. If the toolkit agent is missing, show a setup error |
| Chat input | Work-order text plus filtered failure modes |
| Chat output | JSON: `failure_mode_external_id`, `reasoning` |

Behavioral defaults (agent, sample taxonomy, sample work orders, data-model and fetch limits) live on the toolkit config node and are loaded at startup. Changing them means redeploying the `work_order_classifier` Toolkit module. `deployments` is deploy-time only and is not read by the app. Manual edits to agent instructions in Fusion can break parsing; the app expects JSON only. A later `cdf deploy` overwrites those edits.

---

## Constraints

| Constraint | Detail |
|------------|--------|
| One work order per classification | Recent fetch lists many rows; Classify runs on one row |
| No bulk write-back | Each save is a separate confirmed upsert of one property |
| No confidence score | Result is an ID plus reasoning |
| Recent count | 1 up to `fetch.pageLimit` (default 1000, a Toolkit variable). The DMS query pages with at most that many instances per request until the requested count is reached |
| One helper agent per project | External ID is `{project}_{suffix}` and not configurable in the UI |
| Sample taxonomy | The node's sample covers every listed asset class with generic ISO 14224-based failure modes, pending SME review. It is a starting template |
| Permissions | Agent, Files, and instance write errors surface when the action runs, not as a pre-flight checklist |
| Session | Classification results are in memory. Config drafts are in localStorage until Save to Cognite |

---

## Workflow map

| UI surface | What it does |
|------------|----------------|
| Classifier → Enter text | Manual text and asset class → classify. No CDF write-back |
| Classifier → Lookup by ID | Fetch one node → classify → optional write-back and eval set |
| Classifier → Recent | Query N nodes → classify one row → optional write-back and eval set |
| Configuration → Agent | Startup status, live agent details, update model and runtime |
| Configuration → General | Data model identity and config import/export/sync/reset |
| Configuration → Work Orders | Instance space, view, paths, text fields, write-back field, lookup fields |
| Configuration → Work orders | View, instance space, text and lookup fields, asset-class path, related views, write-back field |
| Configuration → Asset Classes | Taxonomy scope list |
| Configuration → Failure Modes | Names, descriptions, class scope, external IDs written back |

---

## Success criteria

- A single work order shows an AI-suggested failure mode and reasoning, and nothing is written until a person confirms.
- An analyst can look up one work order and complete review without using the CDF API console.
- An admin can change the taxonomy and data-model binding in Configuration and share it to every user in the project.
- Accepted CDF classifications can be accumulated into a downloadable YAML eval set.
