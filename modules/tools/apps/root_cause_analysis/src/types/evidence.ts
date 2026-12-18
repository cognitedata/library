import type { RelatedAssetInstanceType } from "@/services/cdfViews";
import type {
	InstanceRef,
	ParsedEvidence,
	ParsedEvidenceRefs,
} from "@/services/dataRetrievalTypes";
import {
	createEmptyParsedEvidence,
	DATA_RETRIEVAL_REF_RESOURCE_DEFS,
} from "@/services/dataRetrievalTypes";
import type { InstanceDirectRef } from "@/utils/cdfDirectRef";

export interface RelatedAssetRef extends InstanceRef {
	type: RelatedAssetInstanceType;
	parentRef?: InstanceDirectRef;
}

/** Normalize persisted or legacy agent payloads into {@link ParsedEvidence}. */
export function normalizeParsedEvidence(data: unknown): ParsedEvidence {
	if (!data || typeof data !== "object") {
		return createEmptyParsedEvidence();
	}

	const record = data as Record<string, unknown>;
	const normalized = createEmptyParsedEvidence();

	const assignRefList = <K extends keyof ParsedEvidenceRefs>(
		key: K,
		sourceKey: string
	) => {
		if (Array.isArray(record[sourceKey])) {
			normalized[key] = record[sourceKey] as ParsedEvidenceRefs[K];
		}
	};

	for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
		assignRefList(def.id, def.id);
	}

	if (Array.isArray(record.assets)) {
		normalized.assets = record.assets as RelatedAssetRef[];
	} else if (Array.isArray(record.relatedAssets)) {
		normalized.assets = record.relatedAssets as RelatedAssetRef[];
	}

	return normalized;
}
