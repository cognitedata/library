/** Client tool schemas sent with RCA agent chat requests. */

import { resolveAppConfig } from "@/app-config/load";
import type { AppConfig } from "@/app-config/types";

export function getNavigateCauseMapClientTool(config?: AppConfig) {
	return {
		type: "clientTool" as const,
		clientTool: {
			name: "navigate_cause_map" as const,
			description:
				resolveAppConfig(config).prompts.navigateCauseMapToolDescription,
			parameters: {
				type: "object" as const,
				properties: {
					level_name: {
						type: "string" as const,
						description:
							'Human-readable level name (e.g. "Equipment Class", "Failure Mode")',
					},
					parent_path: {
						type: "array" as const,
						description:
							'Navigation path keys so far. [] at equipment class; ["cause_map_PU"] at failure mode, etc.',
						items: { type: "string" as const },
					},
					evaluations: {
						type: "array" as const,
						description: "Evaluation of EACH item at this level.",
						items: {
							type: "object" as const,
							properties: {
								key: { type: "string" as const },
								label: { type: "string" as const },
								relevant: { type: "boolean" as const },
								reason: { type: "string" as const },
							},
							required: ["key", "label", "relevant", "reason"] as const,
						},
					},
					selected_key: {
						type: "string" as const,
						description: "Key of the selected relevant item to drill into",
					},
				},
				required: [
					"level_name",
					"parent_path",
					"evaluations",
					"selected_key",
				] as const,
			},
		},
	};
}

export function getRcaClientTools(config?: AppConfig) {
	return [getNavigateCauseMapClientTool(config)];
}
