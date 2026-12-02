/**
 * Golden tests: pin the rendered text of every prompt builder. They were captured from the
 * hard-coded builders before the prompt text moved into the config node, and must stay unchanged.
 */
import { describe, expect, it } from "vitest";

import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildEvidenceRetrievalPrompt } from "@/services/evidenceRetrievalAgent";
import {
	buildRcaAnalysisPrompt,
	buildSourceReferencingBlock,
} from "@/services/rcaAnalysisAgent";
import { buildLayoutPrompt } from "@/services/rcaCanvasLayoutLLM";
import { buildTimeSeriesSelectionPrompt } from "@/services/rcaCanvasTimeSeriesSelectionLLM";
import type { RcaDataCatalog } from "@/services/rcaDataCatalog";
import {
	buildRcaPaiaResourceText,
	buildRcaPaiaVisibleSeedMessage,
} from "@/services/rcaPaiaContext";

function catalogWithTimeSeries(): RcaDataCatalog {
	return {
		primaryAsset: { space: "sp", externalId: "pump-1", name: "Feed Pump" },
		assetsAndEquipment: [],
		equipmentTagLinks: [],
		timeSeries: [{ space: "sp", externalId: "ts-vib", name: "Vibration" }],
		files: [],
		workOrders: [],
		notifications: [],
		incidents: [],
		limsSamplePoints: [],
		limsResults: [],
	};
}

describe("buildRcaAnalysisPrompt (golden)", () => {
	it("renders the minimal prompt for an unknown equipment class", () => {
		expect(
			buildRcaAnalysisPrompt({
				assetSpace: "sp",
				assetExternalId: "thing-1",
				evidence: createEmptyParsedEvidence(),
			})
		).toMatchInlineSnapshot(`
			"Perform a Root Cause Analysis for CogniteAsset sp/thing-1.
			You have server tools to query time series datapoints and read document content.
			Use them for the most relevant evidence before writing the report.
			Consider maintenance notifications and work orders when explaining symptoms and planned work.
			=== ISO 14224 CAUSE MAP NAVIGATION (REQUIRED) ===
			You MUST call the \`navigate_cause_map\` client tool to walk the ISO 14224 hierarchy.
			The UI updates live as you evaluate each level.
			Call navigate_cause_map at each level IN ORDER:
			LEVEL 1 — Equipment Class (parent_path: [])
			Determine equipment class from asset name, description, and problem statement.
			Select exactly one: cause_map_HE, cause_map_VE, cause_map_CO, or cause_map_PU.
			LEVEL 2 — Failure Mode (parent_path: [equipment_class_key])
			LEVEL 3 — Failure Mechanism (parent_path: [equipment_class, failure_mode])
			LEVEL 4 — Root Cause Category (parent_path: [equipment_class, failure_mode, mechanism])
			For EACH navigate_cause_map call: evaluate ALL siblings with relevant true/false and a brief reason;
			set selected_key to the best match.
			=== 5-WHY ROOT CAUSE ANALYSIS (REQUIRED) ===
			After cause map navigation, perform a structured 5-Why analysis for each plausible root cause.
			Walk from the reported symptom to systemic root cause. Each "why" MUST cite supporting evidence.
			If evidence is insufficient for a step, state that explicitly in Missing Data.
			For EACH root cause analysis, include a markdown table with exactly these columns:
			| Why? | Response | Data | Missing Data |
			| ----- | ----- | ----- | ----- |
			| 1. Why … | Answer to why 1 | cdf-source-ref links to cited evidence (or problem statement text when no corpus item applies) | Data gaps that would clarify this step |
			| 2. Why … | Answer to why 2 | … | … |
			| 3. Why … | … | … | … |
			| 4. Why … | … | … | … |
			| 5. Why … | Root cause statement | … | … |
			Include at least 5 rows (more if the causal chain requires it). After each table, briefly explain
			why this root cause is preferred or alternate, and note any data gaps.
			=== SOURCE REFERENCING (IMPORTANT) ===
			When your report text references any timeseries, file, work order, notification, asset, or equipment
			from the evidence lists below, you MUST use this markdown link format so the UI can render
			auditable source badges:
			  - Files: [Display Name - Description](https://cdf-source-ref/file/<space>/<externalId>)
			  - Timeseries: [Display Name - Description](https://cdf-source-ref/timeseries/<space>/<externalId>)
			  - Work Orders: [Display Name](https://cdf-source-ref/workorder/<space>/<externalId>)
			  - Notifications: [Display Name](https://cdf-source-ref/notification/<space>/<externalId>)
			  - Assets: [Display Name](https://cdf-source-ref/asset/<space>/<externalId>)
			  - Equipment: [Display Name](https://cdf-source-ref/equipment/<space>/<externalId>)
			Use the exact space and externalId from the evidence sections below. Prefer asset for functional
			locations and CogniteAsset instances. In the shipped Cognite Core mapping, equipment-like children
			are also CogniteAsset instances and use the equipment URL segment. If unsure, either segment
			is acceptable — the UI resolves the configured view.
			The primary investigation asset and related assets in the RELATED ASSETS section are linkable.
			Every mention of a cited data source must use cdf-source-ref links.
			In 5-why tables, use cdf-source-ref links in the Data column when citing evidence.
			=== OUTPUT FORMAT (markdown only) ===
			Produce the full RCA report with these sections (use ## headers):
			## RCA Evidence Summary
			### 1. Incident Summary
			- Asset, reported symptom (from problem statement), investigation date
			### 2. Root Cause Analyses
			[5-whys table(s) as specified above, one per plausible root cause]
			### 3. Evidence Summary
			#### 3.1 Time Series Findings
			#### 3.2 Document / File Findings
			#### 3.3 Maintenance Notifications
			#### 3.4 Work Orders
			### 4. ISO 14224 Classification
			- Failure mode, mechanism, and root cause category from the cause map walk
			### 5. Recommendations
			- Immediate/corrective, short-term/preventive, and long-term/systemic actions in a markdown table
			=== FILES (0) ===
			[]
			=== TIME SERIES (0) ===
			[]
			=== WORK ORDERS (0) ===
			[]
			=== NOTIFICATIONS (0) ===
			[]
			Return ONLY the markdown report — no JSON wrapper."
		`);
	});

	it("renders every optional block", () => {
		expect(
			buildRcaAnalysisPrompt({
				assetSpace: "sp",
				assetExternalId: "pump-1",
				assetName: "Booster Pump",
				problemDescription: "High vibration\n\nStarted after restart",
				startingNotification: {
					space: "idm",
					externalId: "N-1",
					title: "Vibration alarm",
					description: "Threshold exceeded",
					dueDate: "2026-07-01",
				},
				evidence: {
					...createEmptyParsedEvidence(),
					timeSeries: [
						{ space: "sp", externalId: "ts-vib", name: "Vibration" },
					],
					assets: [{ space: "sp", externalId: "eq-1", type: "equipment" }],
				},
			})
		).toMatchInlineSnapshot(`
			"Perform a Root Cause Analysis for CogniteAsset sp/pump-1.
			Asset name: Booster Pump
			=== INVESTIGATION STARTING NOTIFICATION ===
			External ID: N-1
			Title: Vibration alarm
			Description: Threshold exceeded
			Date: 2026-07-01
			=== PROBLEM DESCRIPTION ===
			High vibration

			Started after restart
			You have server tools to query time series datapoints and read document content.
			Use them for the most relevant evidence before writing the report.
			Consider maintenance notifications and work orders when explaining symptoms and planned work.
			=== ISO 14224 CAUSE MAP NAVIGATION (REQUIRED) ===
			You MUST call the \`navigate_cause_map\` client tool to walk the ISO 14224 hierarchy.
			The UI updates live as you evaluate each level.
			Call navigate_cause_map at each level IN ORDER:
			LEVEL 1 — Equipment Class (parent_path: [])
			Suggested class: Pumps (cause_map_PU).
			Select cause_map_PU unless evidence strongly contradicts.
			LEVEL 2 — Failure Mode (parent_path: [equipment_class_key])
			LEVEL 3 — Failure Mechanism (parent_path: [equipment_class, failure_mode])
			LEVEL 4 — Root Cause Category (parent_path: [equipment_class, failure_mode, mechanism])
			For EACH navigate_cause_map call: evaluate ALL siblings with relevant true/false and a brief reason;
			set selected_key to the best match.
			=== 5-WHY ROOT CAUSE ANALYSIS (REQUIRED) ===
			After cause map navigation, perform a structured 5-Why analysis for each plausible root cause.
			Walk from the reported symptom to systemic root cause. Each "why" MUST cite supporting evidence.
			If evidence is insufficient for a step, state that explicitly in Missing Data.
			For EACH root cause analysis, include a markdown table with exactly these columns:
			| Why? | Response | Data | Missing Data |
			| ----- | ----- | ----- | ----- |
			| 1. Why … | Answer to why 1 | cdf-source-ref links to cited evidence (or problem statement text when no corpus item applies) | Data gaps that would clarify this step |
			| 2. Why … | Answer to why 2 | … | … |
			| 3. Why … | … | … | … |
			| 4. Why … | … | … | … |
			| 5. Why … | Root cause statement | … | … |
			Include at least 5 rows (more if the causal chain requires it). After each table, briefly explain
			why this root cause is preferred or alternate, and note any data gaps.
			=== SOURCE REFERENCING (IMPORTANT) ===
			When your report text references any timeseries, file, work order, notification, asset, or equipment
			from the evidence lists below, you MUST use this markdown link format so the UI can render
			auditable source badges:
			  - Files: [Display Name - Description](https://cdf-source-ref/file/<space>/<externalId>)
			  - Timeseries: [Display Name - Description](https://cdf-source-ref/timeseries/<space>/<externalId>)
			  - Work Orders: [Display Name](https://cdf-source-ref/workorder/<space>/<externalId>)
			  - Notifications: [Display Name](https://cdf-source-ref/notification/<space>/<externalId>)
			  - Assets: [Display Name](https://cdf-source-ref/asset/<space>/<externalId>)
			  - Equipment: [Display Name](https://cdf-source-ref/equipment/<space>/<externalId>)
			Use the exact space and externalId from the evidence sections below. Prefer asset for functional
			locations and CogniteAsset instances. In the shipped Cognite Core mapping, equipment-like children
			are also CogniteAsset instances and use the equipment URL segment. If unsure, either segment
			is acceptable — the UI resolves the configured view.
			The primary investigation asset and related assets in the RELATED ASSETS section are linkable.
			Every mention of a cited data source must use cdf-source-ref links.
			In 5-why tables, use cdf-source-ref links in the Data column when citing evidence.
			=== OUTPUT FORMAT (markdown only) ===
			Produce the full RCA report with these sections (use ## headers):
			## RCA Evidence Summary
			### 1. Incident Summary
			- Asset, reported symptom (from problem statement), investigation date
			### 2. Root Cause Analyses
			[5-whys table(s) as specified above, one per plausible root cause]
			### 3. Evidence Summary
			#### 3.1 Time Series Findings
			#### 3.2 Document / File Findings
			#### 3.3 Maintenance Notifications
			#### 3.4 Work Orders
			### 4. ISO 14224 Classification
			- Failure mode, mechanism, and root cause category from the cause map walk
			### 5. Recommendations
			- Immediate/corrective, short-term/preventive, and long-term/systemic actions in a markdown table
			=== ISO 14224 EQUIPMENT PROFILE (reference) ===
			Class: Pump – Centrifugal
			Table: ISO 14224:2016 Table B.6
			=== RELATED ASSETS AND EQUIPMENT (1) ===
			[
			  {
			    "space": "sp",
			    "externalId": "eq-1",
			    "type": "equipment"
			  }
			]
			=== FILES (0) ===
			[]
			=== TIME SERIES (1) ===
			[
			  {
			    "space": "sp",
			    "externalId": "ts-vib",
			    "name": "Vibration"
			  }
			]
			=== WORK ORDERS (0) ===
			[]
			=== NOTIFICATIONS (0) ===
			[]
			Return ONLY the markdown report — no JSON wrapper."
		`);
	});
});

describe("buildSourceReferencingBlock (golden)", () => {
	it("renders the source referencing lines", () => {
		expect(buildSourceReferencingBlock()).toMatchInlineSnapshot(`
			[
			  "=== SOURCE REFERENCING (IMPORTANT) ===",
			  "When your report text references any timeseries, file, work order, notification, asset, or equipment",
			  "from the evidence lists below, you MUST use this markdown link format so the UI can render",
			  "auditable source badges:",
			  "  - Files: [Display Name - Description](https://cdf-source-ref/file/<space>/<externalId>)",
			  "  - Timeseries: [Display Name - Description](https://cdf-source-ref/timeseries/<space>/<externalId>)",
			  "  - Work Orders: [Display Name](https://cdf-source-ref/workorder/<space>/<externalId>)",
			  "  - Notifications: [Display Name](https://cdf-source-ref/notification/<space>/<externalId>)",
			  "  - Assets: [Display Name](https://cdf-source-ref/asset/<space>/<externalId>)",
			  "  - Equipment: [Display Name](https://cdf-source-ref/equipment/<space>/<externalId>)",
			  "",
			  "Use the exact space and externalId from the evidence sections below. Prefer asset for functional",
			  "locations and CogniteAsset instances. In the shipped Cognite Core mapping, equipment-like children",
			  "are also CogniteAsset instances and use the equipment URL segment. If unsure, either segment",
			  "is acceptable — the UI resolves the configured view.",
			  "",
			  "The primary investigation asset and related assets in the RELATED ASSETS section are linkable.",
			  "Every mention of a cited data source must use cdf-source-ref links.",
			  "",
			  "In 5-why tables, use cdf-source-ref links in the Data column when citing evidence.",
			  "",
			]
		`);
	});
});

describe("buildEvidenceRetrievalPrompt (golden)", () => {
	it("renders without a problem description", () => {
		expect(
			buildEvidenceRetrievalPrompt({
				assetSpace: "sp",
				assetExternalId: "pump-1",
			})
		).toMatchInlineSnapshot(`
			"Primary asset space: sp
			Primary asset external ID: pump-1

			Retrieve evidence for this asset using the Query tool only.
			Bucket every instance by its Cognite view:
			- files → file instances only
			- time_series → timeSeries instances only
			- work_orders → workOrder instances only
			- notifications → notification instances only
			- related_entities → CogniteAsset instances only; equipment-like children use the equipment type (legacy key: related_assets)
			Never place time series, assets, or equipment in files. Omit instances whose view does not match.
			Return JSON only with files, time_series, work_orders, notifications, related_entities arrays."
		`);
	});

	it("renders with a problem description", () => {
		expect(
			buildEvidenceRetrievalPrompt({
				assetSpace: "sp",
				assetExternalId: "pump-1",
				problemDescription: "  High vibration  ",
			})
		).toMatchInlineSnapshot(`
			"Primary asset space: sp
			Primary asset external ID: pump-1
			Problem description: High vibration

			Retrieve evidence for this asset using the Query tool only.
			Bucket every instance by its Cognite view:
			- files → file instances only
			- time_series → timeSeries instances only
			- work_orders → workOrder instances only
			- notifications → notification instances only
			- related_entities → CogniteAsset instances only; equipment-like children use the equipment type (legacy key: related_assets)
			Never place time series, assets, or equipment in files. Omit instances whose view does not match.
			Return JSON only with files, time_series, work_orders, notifications, related_entities arrays."
		`);
	});
});

describe("buildLayoutPrompt (golden)", () => {
	it("renders the layout prompt with report and catalog", () => {
		expect(
			buildLayoutPrompt({
				rcaText: "  ## Report\nBearing wear.  ",
				catalog: catalogWithTimeSeries(),
			})
		).toMatchInlineSnapshot(`
			"You are structuring an industrial canvas layout for a root-cause analysis investigation.
			Read the RCA report below and respond with ONLY a single JSON object matching this schema (no markdown prose):
			{
			  "rcas": [
			    {
			      "groupNumber": 1,
			      "title": "Possible Root Cause title from report",
			      "rootCauseStatement": "One to two sentence problem description plus a one or two sentence root cause statement",
			      "stickyNote": { "text": "Root cause statement + concise 5-whys summary" },
			      "steps": [
			        {
			          "stepNumber": 1,
			          "question": "Why did [symptom or prior answer] occur?",
			          "answer": "Answer from the report",
			          "fdmRefs": [
			            {
			              "resourceType": "asset|timeseries|file|workorder|incident|limssamplepoint|limsresult",
			              "space": "from catalog only",
			              "externalId": "from catalog only",
			              "label": "optional display label"
			            }
			          ],
			          "textOnlyEvidence": ["optional bullets with no CDF ref for this step"]
			          "missingData": ["optional list of data that is missing and how it would be relevant"]
			        }
			      ]
			    }
			  ]
			}

			Extraction rules (from the report text):
			- Find each independent RCA pathway (e.g. "Possible Root Cause 1", "4.1 Possible Root Cause …").
			- For each pathway, extract rootCauseStatement, stickyNote summary, and the full 5-why chain as steps.
			- Each step must include question, answer, and fdmRefs for evidence cited in that step.
			- Evidence may appear as cdf-source-ref links (https://cdf-source-ref/<type>/<space>/<externalId>) or prose IDs that match the catalog.
			- Put evidence on the step where it is cited in the report — do not merge refs across steps.

			Layout rules (for the JSON output):
			- One entry in rcas per pathway only — do NOT create an RCA for primary asset / FLOC context.
			- groupNumber: sequential starting at 1 in report order; title from the pathway heading.
			- steps: one object per 5-why step, stepNumber 1–5 in order, with that step's question and answer verbatim from the report.
			- fdmRefs on each step: only catalog-backed resources cited as evidence for that step.
			- Never invent space or externalId values — use only the data catalog below.
			- textOnlyEvidence on a step: short bullets for evidence mentioned in that step with no matching catalog entry.

			=== RCA REPORT ===
			## Report
			Bearing wear.

			=== DATA CATALOG (only valid refs) ===
			Primary asset: sp:pump-1
			  name: Feed Pump
			=== RELATED ASSETS AND EQUIPMENT (0) ===
			[]
			=== AVAILABLE TIME SERIES (1) ===
			[
			  {
			    "space": "sp",
			    "externalId": "ts-vib",
			    "name": "Vibration"
			  }
			]
			=== AVAILABLE FILES (0) ===
			[]
			=== WORK ORDERS (0) ===
			[]
			=== NOTIFICATIONS (0) ===
			[]
			=== INCIDENTS (0) ===
			[]
			=== LIMS SAMPLE POINTS (0) ===
			[]
			=== LIMS RESULTS (0) ===
			[]
			Use only space/externalId pairs from these lists. Work order IDs in prose may match externalId exactly or as a suffix."
		`);
	});

	it("renders an empty report", () => {
		expect(
			buildLayoutPrompt({ rcaText: "  ", catalog: catalogWithTimeSeries() })
		).toMatchInlineSnapshot(`
			"You are structuring an industrial canvas layout for a root-cause analysis investigation.
			Read the RCA report below and respond with ONLY a single JSON object matching this schema (no markdown prose):
			{
			  "rcas": [
			    {
			      "groupNumber": 1,
			      "title": "Possible Root Cause title from report",
			      "rootCauseStatement": "One to two sentence problem description plus a one or two sentence root cause statement",
			      "stickyNote": { "text": "Root cause statement + concise 5-whys summary" },
			      "steps": [
			        {
			          "stepNumber": 1,
			          "question": "Why did [symptom or prior answer] occur?",
			          "answer": "Answer from the report",
			          "fdmRefs": [
			            {
			              "resourceType": "asset|timeseries|file|workorder|incident|limssamplepoint|limsresult",
			              "space": "from catalog only",
			              "externalId": "from catalog only",
			              "label": "optional display label"
			            }
			          ],
			          "textOnlyEvidence": ["optional bullets with no CDF ref for this step"]
			          "missingData": ["optional list of data that is missing and how it would be relevant"]
			        }
			      ]
			    }
			  ]
			}

			Extraction rules (from the report text):
			- Find each independent RCA pathway (e.g. "Possible Root Cause 1", "4.1 Possible Root Cause …").
			- For each pathway, extract rootCauseStatement, stickyNote summary, and the full 5-why chain as steps.
			- Each step must include question, answer, and fdmRefs for evidence cited in that step.
			- Evidence may appear as cdf-source-ref links (https://cdf-source-ref/<type>/<space>/<externalId>) or prose IDs that match the catalog.
			- Put evidence on the step where it is cited in the report — do not merge refs across steps.

			Layout rules (for the JSON output):
			- One entry in rcas per pathway only — do NOT create an RCA for primary asset / FLOC context.
			- groupNumber: sequential starting at 1 in report order; title from the pathway heading.
			- steps: one object per 5-why step, stepNumber 1–5 in order, with that step's question and answer verbatim from the report.
			- fdmRefs on each step: only catalog-backed resources cited as evidence for that step.
			- Never invent space or externalId values — use only the data catalog below.
			- textOnlyEvidence on a step: short bullets for evidence mentioned in that step with no matching catalog entry.

			=== RCA REPORT ===
			(empty report)

			=== DATA CATALOG (only valid refs) ===
			Primary asset: sp:pump-1
			  name: Feed Pump
			=== RELATED ASSETS AND EQUIPMENT (0) ===
			[]
			=== AVAILABLE TIME SERIES (1) ===
			[
			  {
			    "space": "sp",
			    "externalId": "ts-vib",
			    "name": "Vibration"
			  }
			]
			=== AVAILABLE FILES (0) ===
			[]
			=== WORK ORDERS (0) ===
			[]
			=== NOTIFICATIONS (0) ===
			[]
			=== INCIDENTS (0) ===
			[]
			=== LIMS SAMPLE POINTS (0) ===
			[]
			=== LIMS RESULTS (0) ===
			[]
			Use only space/externalId pairs from these lists. Work order IDs in prose may match externalId exactly or as a suffix."
		`);
	});
});

describe("buildTimeSeriesSelectionPrompt (golden)", () => {
	it("renders the selection prompt", () => {
		expect(
			buildTimeSeriesSelectionPrompt({
				rcaText: "Bearing wear.",
				catalog: catalogWithTimeSeries(),
			})
		).toMatchInlineSnapshot(`
			"You are selecting time series for the primary-asset context section of an industrial root-cause analysis canvas.
			Read the RCA report below and respond with ONLY a single JSON object matching this schema (no markdown prose):
			{
			  "selectedTimeSeries": [
			    {
			      "space": "from list only",
			      "externalId": "from list only",
			      "reason": "optional short rationale"
			    }
			  ]
			}

			Selection rules:
			- Select at most 50 entries.
			- Use only space/externalId pairs from the candidate list — never invent IDs.
			- Prefer sensors cited or implied in the RCA report.
			- Prefer units and names aligned with the failure mode and symptoms described in the report.
			- Be lenient in your selection of time series.  If in doubt about selecting a time series, select it, 
			  but do not exceed 50 time series.

			=== RCA REPORT ===
			Bearing wear.

			=== CANDIDATE TIME SERIES (select from these only, 1 total) ===
			[
			  {
			    "space": "sp",
			    "externalId": "ts-vib",
			    "name": "Vibration"
			  }
			]"
		`);
	});
});

describe("PAIA text (golden)", () => {
	it("renders the resource text and the seed message", () => {
		expect(buildRcaPaiaResourceText("  The report.  ")).toMatchInlineSnapshot(`
			"You are an AI assistant helping the user understand and discuss the following Root Cause Analysis (RCA) report. Answer questions about the report concisely and accurately. Reference specific sections when relevant.

			--- RCA REPORT ---
			The report.
			--- END RCA REPORT ---"
		`);
		expect(buildRcaPaiaVisibleSeedMessage()).toMatchInlineSnapshot(
			`"I've opened the RCA report for this investigation. Read the current RCA draft resource for the full report, and then wait for my questions."`
		);
	});
});
