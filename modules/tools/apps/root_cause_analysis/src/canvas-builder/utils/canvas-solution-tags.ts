/**
 * Industrial Canvas solution tags (Fusion canvas picker filter buttons).
 */

import type { CogniteClient } from "@cognite/sdk";
import { resolveAppConfig } from "@/app-config/load";
import type { AppConfig } from "@/app-config/types";
import type { ViewRef } from "@/services/views";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import type { InstanceDirectRef } from "@/utils/cdfDirectRef";
import { viewIdToSource } from "../config";

export function getSolutionTagView(config?: AppConfig): ViewRef {
	const { view } = resolveAppConfig(config).solutionTag;
	return {
		type: "view",
		space: view.space,
		externalId: view.externalId,
		version: view.version,
	};
}

/** The RCA solution tag node. Canvases already created with its id are filtered by it. */
export function getRcaSolutionTag(config?: AppConfig): {
	instanceSpace: string;
	externalId: string;
	name: string;
} {
	const { instanceSpace, externalId, name } =
		resolveAppConfig(config).solutionTag;
	return { instanceSpace, externalId, name };
}

export type SolutionTagInstanceRef = InstanceDirectRef;

export function rcaSolutionTagInstanceRef(
	config?: AppConfig
): SolutionTagInstanceRef {
	const tag = getRcaSolutionTag(config);
	return { externalId: tag.externalId, space: tag.instanceSpace };
}

export async function ensureRcaSolutionTag(
	client: CogniteClient,
	config?: AppConfig
): Promise<void> {
	const tag = getRcaSolutionTag(config);
	await cdfTaskRunner.schedule(() =>
		client.instances.upsert({
			items: [
				{
					instanceType: "node",
					space: tag.instanceSpace,
					externalId: tag.externalId,
					sources: [
						{
							...viewIdToSource(getSolutionTagView(config)),
							properties: { name: tag.name },
						},
					],
				},
			],
		})
	);
}

export function readSolutionTagsFromRootProperties(
	properties: Record<string, unknown>
): SolutionTagInstanceRef[] | undefined {
	const raw = properties.solutionTags;
	if (!Array.isArray(raw)) return undefined;

	const tags: SolutionTagInstanceRef[] = [];
	for (const item of raw) {
		if (!item || typeof item !== "object") continue;
		const record = item as Record<string, unknown>;
		const space = typeof record.space === "string" ? record.space : "";
		const externalId =
			(typeof record.externalId === "string" ? record.externalId : null) ??
			(typeof record.external_id === "string" ? record.external_id : null);
		if (space && externalId) {
			tags.push({ space, externalId });
		}
	}
	return tags.length > 0 ? tags : undefined;
}
