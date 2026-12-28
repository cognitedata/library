import { resolveAppConfig } from "@/app-config/load";
import { getEquipmentProfile } from "@/data/iso14224Reference";
import type { AssetSummary, ResolvedAsset } from "@/types/asset";

export function resolveIsoClassHint(
	asset: ResolvedAsset,
	selectedAsset: AssetSummary | null
): string | undefined {
	const isoClassProperties =
		resolveAppConfig().viewMappings.asset?.isoClassProperties ?? [];
	const candidates: string[] = [];

	for (const key of isoClassProperties) {
		const value = asset.properties[key];
		if (typeof value === "string" && value.trim().length > 0) {
			candidates.push(value);
		}
	}

	if (asset.description.trim().length > 0) candidates.push(asset.description);
	if (asset.name.trim().length > 0) candidates.push(asset.name);
	if (selectedAsset?.description?.trim()) {
		candidates.push(selectedAsset.description);
	}
	if (selectedAsset?.name.trim()) candidates.push(selectedAsset.name);

	for (const candidate of candidates) {
		if (getEquipmentProfile(candidate) !== null) {
			return candidate;
		}
	}

	return candidates[0];
}
