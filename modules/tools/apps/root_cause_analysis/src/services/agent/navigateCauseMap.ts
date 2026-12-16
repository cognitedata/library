import { z } from "zod";

import causeMapData from "@/assets/merged_cause_maps.json";
import { pushCauseMapLevel } from "@/stores/causeMapStore";

const FAILURE_MODE_LABELS: Record<string, string> = {
	AIR: "Abnormal Instrument Reading",
	BRD: "Breakdown",
	ELP: "External Leakage — Process",
	ELU: "External Leakage — Utility",
	ERO: "Erratic Output",
	FTS: "Failure to Start",
	HIO: "High Output",
	IHT: "Inherent",
	INL: "Internal Leakage",
	LOO: "Looseness",
	NOI: "Abnormal Noise",
	OHE: "Overheating",
	OTH: "Other",
	PDE: "Parameter Deviation",
	PLU: "Plugged / Blocked",
	SER: "Minor In-Service Problems",
	STD: "Structural Deficiency",
	STP: "Spurious Trip",
	UNK: "Unknown",
	UST: "Unstable",
	VIB: "Abnormal Vibration",
};

type CauseMapValue = CauseMapNode | null | number | string | string[];

interface CauseMapNode {
	[key: string]: CauseMapValue;
}

function isCauseMapNode(value: unknown): value is CauseMapNode {
	if (typeof value !== "object" || value === null || Array.isArray(value)) {
		return false;
	}

	return Object.values(value).every(
		(entry) =>
			typeof entry === "number" ||
			typeof entry === "string" ||
			entry === null ||
			(Array.isArray(entry) &&
				entry.every((item) => typeof item === "string")) ||
			isCauseMapNode(entry)
	);
}

type CauseBlock = Record<string, string[]>;
type NormalizedLeaf = [number | null, string] | [string];
type NormalizedFailureMode = Record<string, number | NormalizedLeaf>;
type NormalizedCauseMapData = {
	causeBlocks: Record<string, CauseBlock>;
	maps: Record<string, Record<string, NormalizedFailureMode>>;
};

function isNormalizedCauseMapData(
	value: unknown
): value is NormalizedCauseMapData {
	if (typeof value !== "object" || value === null || Array.isArray(value)) {
		return false;
	}
	return "causeBlocks" in value && "maps" in value;
}

export function expandCauseMaps(): CauseMapNode {
	if (!isNormalizedCauseMapData(causeMapData)) {
		return {};
	}
	const { causeBlocks, maps } = causeMapData;
	const root: CauseMapNode = {};

	for (const [eqKey, eqVal] of Object.entries(maps)) {
		const eqNode: CauseMapNode = {};
		for (const [fmKey, fmVal] of Object.entries(eqVal)) {
			const fmNode: CauseMapNode = {};
			for (const [mechKey, mechVal] of Object.entries(fmVal)) {
				if (typeof mechVal === "number") {
					fmNode[mechKey] = mechVal;
					continue;
				}
				if (!Array.isArray(mechVal)) continue;
				if (mechVal.length === 1) {
					const block = causeBlocks[String(mechVal[0])];
					fmNode[mechKey] = block ? { ...block } : {};
				} else {
					const [rate, blockId] = mechVal as [number | null, string];
					const block = causeBlocks[blockId];
					fmNode[mechKey] = {
						"Failure Rate": rate,
						...(block ?? {}),
					};
				}
			}
			eqNode[fmKey] = fmNode;
		}
		root[eqKey] = eqNode;
	}

	return root;
}

const causeMapRoot: CauseMapNode = expandCauseMaps();

const causeMapEvaluationSchema = z.object({
	key: z.string(),
	label: z.string(),
	relevant: z.boolean(),
	reason: z.string(),
	failureRate: z.number().optional(),
});

const navigateCauseMapArgsSchema = z.object({
	level_name: z.string().optional(),
	parent_path: z.array(z.string()).default([]),
	selected_key: z.string().min(1),
	evaluations: z.array(causeMapEvaluationSchema).min(1),
});

function lookupCauseMapNode(path: string[]): CauseMapNode | null {
	let node: unknown = causeMapRoot;
	for (const key of path) {
		if (!isCauseMapNode(node) || !(key in node)) {
			return null;
		}
		node = node[key];
	}
	return isCauseMapNode(node) ? node : null;
}

function describeNextLevel(node: CauseMapNode): string {
	const entries = Object.entries(node).filter(([k]) => k !== "Failure Rate");

	if (entries.length === 0) return "No further sub-sections available.";

	const isLeafLevel = entries.every(
		([, v]) => Array.isArray(v) || typeof v === "string"
	);

	if (isLeafLevel) {
		const lines = entries.map(([category, values]) => {
			const items = Array.isArray(values) ? values.join(", ") : String(values);
			return `- ${category}: ${items}`;
		});
		return `Root cause categories:\n${lines.join("\n")}`;
	}

	const lines = entries.map(([key, value]) => {
		const label = FAILURE_MODE_LABELS[key] || key;
		const rate =
			isCauseMapNode(value) && "Failure Rate" in value
				? ` (Failure Rate: ${value["Failure Rate"]})`
				: "";
		return `- ${key}: ${label}${rate}`;
	});
	return `Available items at the next level:\n${lines.join("\n")}`;
}

/** Handles the navigate_cause_map client tool — updates UI store and returns next level to the agent. */
export function handleNavigateCauseMap(args: Record<string, unknown>): {
	ok: boolean;
	text: string;
} {
	const parsed = navigateCauseMapArgsSchema.safeParse(args);
	if (!parsed.success) {
		const issues = parsed.error.issues
			.map((issue) => `${issue.path.join(".") || "args"}: ${issue.message}`)
			.join("; ");
		return {
			ok: false,
			text: `Invalid navigate_cause_map arguments: ${issues}`,
		};
	}

	const levelName = parsed.data.level_name || "Unknown Level";
	const parentPath = parsed.data.parent_path;
	const selectedKey = parsed.data.selected_key;
	const evaluations = parsed.data.evaluations;

	const parentNode =
		parentPath.length > 0 ? lookupCauseMapNode(parentPath) : causeMapRoot;
	if (!parentNode) {
		return {
			ok: false,
			text: `Unknown parent_path: ${JSON.stringify(parentPath)}`,
		};
	}
	if (!(selectedKey in parentNode)) {
		return {
			ok: false,
			text: `Unknown selected_key "${selectedKey}" under parent_path ${JSON.stringify(parentPath)}`,
		};
	}

	const enrichedEvals = evaluations.map((e) => {
		let failureRate = e.failureRate;
		if (failureRate == null && parentNode) {
			const child = parentNode[e.key];
			if (isCauseMapNode(child) && typeof child["Failure Rate"] === "number") {
				failureRate = child["Failure Rate"];
			}
		}
		return { ...e, failureRate };
	});

	pushCauseMapLevel({
		name: levelName,
		evaluations: enrichedEvals,
		selectedKey,
	});

	const selectedPath = [...parentPath, selectedKey];
	const selectedNode = lookupCauseMapNode(selectedPath);

	if (!selectedNode) {
		return {
			ok: true,
			text: `Selected "${selectedKey}" at level "${levelName}". No further sub-sections found — you have reached the end of the cause map for this path.`,
		};
	}

	const nextDescription = describeNextLevel(selectedNode);

	return {
		ok: true,
		text: `Selected "${selectedKey}" at level "${levelName}".\n\n${nextDescription}\n\nIf there are more levels to evaluate, call navigate_cause_map again with the updated parent_path: ${JSON.stringify(selectedPath)}`,
	};
}

export function executeRcaClientTool(action: Record<string, unknown>): {
	ok: boolean;
	text: string;
} {
	const clientTool = (action.clientTool as Record<string, unknown>) || {};
	const toolName = String(clientTool.name || "");

	if (toolName === "navigate_cause_map") {
		const argsStr = clientTool.arguments || "{}";
		let args: Record<string, unknown>;
		try {
			args =
				typeof argsStr === "string"
					? (JSON.parse(argsStr) as Record<string, unknown>)
					: (argsStr as Record<string, unknown>) || {};
		} catch {
			args = {};
		}
		return handleNavigateCauseMap(args);
	}

	return {
		ok: false,
		text: `Unsupported client tool: ${toolName || "unknown"}`,
	};
}
