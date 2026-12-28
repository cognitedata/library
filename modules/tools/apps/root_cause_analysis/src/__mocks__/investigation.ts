import {
	createEmptyParsedEvidence,
	type ParsedEvidence,
} from "@/services/dataRetrievalTypes";
import { buildInvestigationSessionKey } from "@/services/investigationSessionKey";
import {
	INVESTIGATION_SESSION_SCHEMA_VERSION,
	type InvestigationSessionRecord,
} from "@/services/investigationSessionStore";
import { defined } from "@/test/defined";
import {
	EMPTY_REMOVED_EVIDENCE,
	type EvidenceKind,
	type RemovedEvidence,
} from "@/utils/curateEvidence";

export const selectedAsset = {
	space: "cdf_cdm",
	externalId: "pump-001",
	name: "Pump 001",
	sourceId: "SRC-1",
};

export const problemDescription = "Leak detected";

export const sessionKey = defined(
	buildInvestigationSessionKey({
		assetSpace: selectedAsset.space,
		assetExternalId: selectedAsset.externalId,
		problemDescription,
	})
);

export const sampleEvidence: ParsedEvidence = {
	files: [{ space: "cdf_cdm", externalId: "file-1", name: "Manual" }],
	timeSeries: [{ space: "cdf_cdm", externalId: "ts-1", name: "Pressure" }],
	workOrders: [],
	notifications: [],
	assets: [
		{
			space: "cdf_cdm",
			externalId: "eq-1",
			name: "Motor",
			type: "equipment" as const,
		},
	],
};

/** Returns a RemovedEvidence map with the given keys marked removed for `kind`. */
export function removedEvidence(
	kind: EvidenceKind,
	...keys: string[]
): RemovedEvidence {
	return {
		...EMPTY_REMOVED_EVIDENCE,
		[kind]: keys,
	};
}

/** Creates a stored investigation session record with optional top-level overrides. */
export function createStoredSession(
	overrides: Partial<InvestigationSessionRecord> = {}
): InvestigationSessionRecord {
	const base: InvestigationSessionRecord = {
		key: sessionKey,
		schemaVersion: INVESTIGATION_SESSION_SCHEMA_VERSION,
		meta: {
			assetSpace: selectedAsset.space,
			assetExternalId: selectedAsset.externalId,
			problemDescription,
			assetName: selectedAsset.name,
			savedAt: "2026-07-01T12:00:00.000Z",
			lastAccessedAt: "2026-07-01T12:00:00.000Z",
		},
		evidence: {
			data: createEmptyParsedEvidence(),
			removed: { ...EMPTY_REMOVED_EVIDENCE },
			completedAt: "2026-07-01T12:00:00.000Z",
		},
		rca: {
			text: "# RCA draft",
			causeMapLevels: [],
			completedAt: "2026-07-01T13:00:00.000Z",
		},
	};
	return { ...base, ...overrides };
}
