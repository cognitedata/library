import type { InstanceDirectRef } from "@/utils/cdfDirectRef";

export interface AssetSummary extends InstanceDirectRef {
	name: string;
	description?: string;
	sourceId?: string;
	path?: string[];
}

export interface ResolvedAsset extends AssetSummary {
	description: string;
	properties: Record<string, unknown>;
}
