/**
 * sessionStorage persistence for navigation / workflow shell state.
 * Heavy evidence and RCA payloads remain in IndexedDB (investigationSessionStore).
 */

import { z } from "zod";
import type { Page, WorkflowType } from "@/types/navigation";
import type { StartingPointData } from "@/types/startingPoint";
import { sanitizeForKey } from "@/utils/sanitizeForKey";

export const NAVIGATION_SESSION_SCHEMA_VERSION = 2 as const;
const NAVIGATION_SESSION_KEY_PREFIX = "rca-template-nav-session";

const pageSchema = z.enum([
	"landing",
	"incident",
	"equipment-overview",
	"data-retrieval",
	"analysis-rca",
	"report-generation",
]);

const assetSummarySchema = z
	.object({
		space: z.string(),
		externalId: z.string(),
		name: z.string(),
	})
	.passthrough();

const startingPointNotificationSchema = z
	.object({
		space: z.string(),
		externalId: z.string(),
		title: z.string(),
		description: z.string(),
	})
	.passthrough();

const startingPointSchema = z.object({
	asset: assetSummarySchema,
	problemDescription: z.string(),
	notification: startingPointNotificationSchema.optional(),
});

const persistedNavigationSnapshotSchema = z.object({
	schemaVersion: z.literal(NAVIGATION_SESSION_SCHEMA_VERSION),
	savedAt: z.string(),
	currentPage: pageSchema,
	activeFlow: z.literal("investigation").nullable(),
	startingPoint: startingPointSchema.nullable(),
});

export interface PersistedNavigationSnapshot {
	schemaVersion: typeof NAVIGATION_SESSION_SCHEMA_VERSION;
	savedAt: string;
	currentPage: Page;
	activeFlow: WorkflowType;
	startingPoint: StartingPointData | null;
}

export interface NavigationPersistedState {
	currentPage: Page;
	activeFlow: WorkflowType;
	startingPoint: StartingPointData | null;
}

export function buildNavigationSessionStorageKey(
	project?: string,
	appId?: string,
	userIdentifier?: string
): string | null {
	if (!project?.trim()) return null;

	const parts = [NAVIGATION_SESSION_KEY_PREFIX, sanitizeForKey(project.trim())];
	if (appId?.trim()) {
		parts.push(sanitizeForKey(appId.trim()));
	}
	if (userIdentifier?.trim()) {
		parts.push(sanitizeForKey(userIdentifier.trim()));
	}
	return parts.join("-");
}

export function parseNavigationSnapshot(
	raw: string
): PersistedNavigationSnapshot | null {
	try {
		const result = persistedNavigationSnapshotSchema.safeParse(JSON.parse(raw));
		return result.success ? result.data : null;
	} catch {
		return null;
	}
}

export function loadNavigationSnapshot(
	storageKey: string
): PersistedNavigationSnapshot | null {
	if (typeof sessionStorage === "undefined") return null;
	try {
		const raw = sessionStorage.getItem(storageKey);
		if (!raw) return null;
		const snapshot = parseNavigationSnapshot(raw);
		if (!snapshot) {
			sessionStorage.removeItem(storageKey);
		}
		return snapshot;
	} catch {
		return null;
	}
}

export function saveNavigationSnapshot(
	storageKey: string,
	snapshot: PersistedNavigationSnapshot
): void {
	if (typeof sessionStorage === "undefined") return;
	try {
		sessionStorage.setItem(storageKey, JSON.stringify(snapshot));
	} catch {
		// sessionStorage may be unavailable or full — navigation still works in memory
	}
}

export function clearNavigationSnapshot(storageKey: string): void {
	if (typeof sessionStorage === "undefined") return;
	try {
		sessionStorage.removeItem(storageKey);
	} catch {
		// ignore
	}
}

export function createNavigationSnapshot(
	state: NavigationPersistedState
): PersistedNavigationSnapshot {
	return {
		schemaVersion: NAVIGATION_SESSION_SCHEMA_VERSION,
		savedAt: new Date().toISOString(),
		currentPage: state.currentPage,
		activeFlow: state.activeFlow,
		startingPoint: state.startingPoint,
	};
}
