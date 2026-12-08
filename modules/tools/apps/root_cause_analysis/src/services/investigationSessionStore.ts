/**
 * IndexedDB persistence for investigation sessions (evidence + RCA layers).
 */

import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import type { SessionInput } from "@/services/investigationNavigation";
import {
	buildInvestigationSessionKey,
	type IntakeIdentity,
} from "@/services/investigationSessionKey";
import type { CauseMapLevel } from "@/stores/causeMapStore";
import type { StartingPointNotification } from "@/types/startingPoint";
import {
	EMPTY_REMOVED_EVIDENCE,
	type RemovedEvidence,
} from "@/utils/curateEvidence";

const INVESTIGATION_DB_NAME = "rca-template-investigations";
const INVESTIGATION_DB_VERSION = 1;
const INVESTIGATION_SESSION_STORE = "sessions";
export const MAX_INVESTIGATION_SESSIONS = 10;
const SESSION_WRITE_DEBOUNCE_MS = 100;

export const INVESTIGATION_SESSION_SCHEMA_VERSION = 2 as const;

/** Intake identity + display-only restore helpers (not used in session key). */
export interface InvestigationSessionMeta extends IntakeIdentity {
	assetName: string;
	assetDescription?: string;
	assetSourceId?: string;
	notification?: StartingPointNotification;
	savedAt: string;
	lastAccessedAt: string;
}

export interface InvestigationEvidenceLayer {
	data: ParsedEvidence;
	removed: RemovedEvidence;
	completedAt: string;
}

export interface InvestigationRcaLayer {
	text: string;
	causeMapLevels: CauseMapLevel[];
	completedAt: string;
}

/**
 * Dedicated serializable investigation snapshot.
 * Evidence and RCA payloads are stored as JSON blobs — new fields on those types persist automatically.
 */
export interface InvestigationSessionRecord {
	key: string;
	schemaVersion: typeof INVESTIGATION_SESSION_SCHEMA_VERSION;
	meta: InvestigationSessionMeta;
	evidence?: InvestigationEvidenceLayer;
	rca?: InvestigationRcaLayer;
}

type InvestigationStoreErrorCode = "unavailable" | "quota_exceeded" | "unknown";

class InvestigationStoreError extends Error {
	readonly code: InvestigationStoreErrorCode;

	constructor(code: InvestigationStoreErrorCode, message: string) {
		super(message);
		this.name = "InvestigationStoreError";
		this.code = code;
	}
}

function isIndexedDbAvailable(): boolean {
	return typeof indexedDB !== "undefined";
}

function requestToPromise<T>(request: IDBRequest<T>): Promise<T> {
	return new Promise((resolve, reject) => {
		request.onsuccess = () => resolve(request.result);
		request.onerror = () =>
			reject(request.error ?? new Error("IndexedDB request failed"));
	});
}

function transactionDone(tx: IDBTransaction): Promise<void> {
	return new Promise((resolve, reject) => {
		tx.oncomplete = () => resolve();
		tx.onerror = () =>
			reject(tx.error ?? new Error("IndexedDB transaction failed"));
		tx.onabort = () =>
			reject(tx.error ?? new Error("IndexedDB transaction aborted"));
	});
}

let dbPromise: Promise<IDBDatabase> | null = null;
type PendingSessionWrite = {
	record: InvestigationSessionRecord;
	timer: ReturnType<typeof setTimeout>;
	waiters: Array<{
		resolve: () => void;
		reject: (error: unknown) => void;
	}>;
};

const pendingSessionWrites = new Map<string, PendingSessionWrite>();
const sessionKeyLocks = new Map<string, Promise<void>>();

export function resetInvestigationDbForTests(): void {
	dbPromise = null;
	for (const pending of pendingSessionWrites.values()) {
		clearTimeout(pending.timer);
	}
	pendingSessionWrites.clear();
	sessionKeyLocks.clear();
}

async function withSessionKeyLock<T>(
	key: string,
	fn: () => Promise<T>
): Promise<T> {
	const previous = sessionKeyLocks.get(key) ?? Promise.resolve();
	let release!: () => void;
	const current = new Promise<void>((resolve) => {
		release = resolve;
	});
	const next = previous.then(() => current);
	sessionKeyLocks.set(key, next);

	await previous;
	try {
		return await fn();
	} finally {
		release();
		if (sessionKeyLocks.get(key) === next) {
			sessionKeyLocks.delete(key);
		}
	}
}

async function openInvestigationDb(): Promise<IDBDatabase> {
	if (!isIndexedDbAvailable()) {
		throw new InvestigationStoreError(
			"unavailable",
			"IndexedDB is not available in this environment"
		);
	}

	if (!dbPromise) {
		dbPromise = new Promise((resolve, reject) => {
			const request = indexedDB.open(
				INVESTIGATION_DB_NAME,
				INVESTIGATION_DB_VERSION
			);
			request.onupgradeneeded = () => {
				const db = request.result;
				if (!db.objectStoreNames.contains(INVESTIGATION_SESSION_STORE)) {
					db.createObjectStore(INVESTIGATION_SESSION_STORE, { keyPath: "key" });
				}
			};
			request.onsuccess = () => resolve(request.result);
			request.onerror = () => {
				dbPromise = null;
				reject(
					request.error ??
						new InvestigationStoreError("unknown", "Failed to open IndexedDB")
				);
			};
		});
	}

	return dbPromise;
}

function wrapStoreError(err: unknown): InvestigationStoreError {
	if (err instanceof InvestigationStoreError) return err;
	const name = err instanceof DOMException ? err.name : "";
	if (name === "QuotaExceededError") {
		return new InvestigationStoreError(
			"quota_exceeded",
			"Investigation cache storage is full"
		);
	}
	if (!isIndexedDbAvailable()) {
		return new InvestigationStoreError(
			"unavailable",
			"IndexedDB is not available"
		);
	}
	const message =
		err instanceof Error ? err.message : "Unknown IndexedDB error";
	return new InvestigationStoreError("unknown", message);
}

function nowIso(): string {
	return new Date().toISOString();
}

function buildMeta(input: SessionInput): InvestigationSessionMeta {
	const timestamp = nowIso();
	return {
		...input.identity,
		assetName: input.assetName,
		assetDescription: input.assetDescription,
		assetSourceId: input.assetSourceId,
		notification: input.notification,
		savedAt: timestamp,
		lastAccessedAt: timestamp,
	};
}

function mergeDisplayFieldsIntoMeta(
	meta: InvestigationSessionMeta,
	input: SessionInput
): void {
	meta.problemDescription = input.identity.problemDescription;
	meta.assetName = input.assetName;
	meta.assetDescription = input.assetDescription;
	meta.assetSourceId = input.assetSourceId;
	meta.notification = input.notification;
	if (input.identity.notificationSpace) {
		meta.notificationSpace = input.identity.notificationSpace;
	} else {
		delete meta.notificationSpace;
	}
	if (input.identity.notificationExternalId) {
		meta.notificationExternalId = input.identity.notificationExternalId;
	} else {
		delete meta.notificationExternalId;
	}
}

export async function getSession(
	key: string
): Promise<InvestigationSessionRecord | null> {
	try {
		const db = await openInvestigationDb();
		const tx = db.transaction(INVESTIGATION_SESSION_STORE, "readonly");
		const store = tx.objectStore(INVESTIGATION_SESSION_STORE);
		const record = await requestToPromise(
			store.get(key) as IDBRequest<InvestigationSessionRecord | undefined>
		);
		await transactionDone(tx);
		return record ?? null;
	} catch (err) {
		throw wrapStoreError(err);
	}
}

export async function listSessions(): Promise<InvestigationSessionRecord[]> {
	try {
		const db = await openInvestigationDb();
		const tx = db.transaction(INVESTIGATION_SESSION_STORE, "readonly");
		const store = tx.objectStore(INVESTIGATION_SESSION_STORE);
		const records = await requestToPromise(
			store.getAll() as IDBRequest<InvestigationSessionRecord[]>
		);
		await transactionDone(tx);
		return records;
	} catch (err) {
		throw wrapStoreError(err);
	}
}

async function writeSessionNow(
	record: InvestigationSessionRecord
): Promise<void> {
	const db = await openInvestigationDb();
	const tx = db.transaction(INVESTIGATION_SESSION_STORE, "readwrite");
	const store = tx.objectStore(INVESTIGATION_SESSION_STORE);
	store.put(record);
	await transactionDone(tx);
}

function putSession(record: InvestigationSessionRecord): Promise<void> {
	const pending = pendingSessionWrites.get(record.key);
	if (pending) {
		pending.record = record;
		clearTimeout(pending.timer);
		pending.timer = setTimeout(() => {
			void flushSessionWrite(record.key);
		}, SESSION_WRITE_DEBOUNCE_MS);
		return new Promise((resolve, reject) => {
			pending.waiters.push({ resolve, reject });
		});
	}

	const waiters: PendingSessionWrite["waiters"] = [];
	const next: PendingSessionWrite = {
		record,
		timer: setTimeout(() => {
			void flushSessionWrite(record.key);
		}, SESSION_WRITE_DEBOUNCE_MS),
		waiters,
	};
	pendingSessionWrites.set(record.key, next);

	return new Promise((resolve, reject) => {
		waiters.push({ resolve, reject });
	});
}

async function flushSessionWrite(key: string): Promise<void> {
	const pending = pendingSessionWrites.get(key);
	if (!pending) return;
	pendingSessionWrites.delete(key);

	try {
		await writeSessionNow(pending.record);
		for (const waiter of pending.waiters) {
			waiter.resolve();
		}
	} catch (error) {
		for (const waiter of pending.waiters) {
			waiter.reject(error);
		}
	}
}

function cancelPendingSessionWrite(key: string): void {
	const pending = pendingSessionWrites.get(key);
	if (!pending) return;

	clearTimeout(pending.timer);
	pendingSessionWrites.delete(key);
	const error = new Error("Session write canceled because session was deleted");
	for (const waiter of pending.waiters) {
		waiter.reject(error);
	}
}

async function deleteSession(key: string): Promise<void> {
	cancelPendingSessionWrite(key);
	const db = await openInvestigationDb();
	const tx = db.transaction(INVESTIGATION_SESSION_STORE, "readwrite");
	const store = tx.objectStore(INVESTIGATION_SESSION_STORE);
	store.delete(key);
	await transactionDone(tx);
}

export async function touchSession(key: string): Promise<void> {
	await withSessionKeyLock(key, async () => {
		const existing = await getSession(key);
		if (!existing) return;
		existing.meta.lastAccessedAt = nowIso();
		await putSession(existing);
	});
}

async function evictOldestBeyond(
	limit: number,
	excludeKey?: string
): Promise<void> {
	const sessions = await listSessions();
	if (sessions.length <= limit) return;

	const candidates = excludeKey
		? sessions.filter((session) => session.key !== excludeKey)
		: sessions;
	const sorted = [...candidates].sort(
		(left, right) =>
			new Date(left.meta.lastAccessedAt).getTime() -
			new Date(right.meta.lastAccessedAt).getTime()
	);
	const toRemove = sorted.slice(0, sessions.length - limit);
	for (const session of toRemove) {
		await deleteSession(session.key);
	}
}

async function upsertSessionBase(
	key: string,
	input: SessionInput
): Promise<InvestigationSessionRecord> {
	const existing = await getSession(key);
	const timestamp = nowIso();
	if (existing) {
		existing.meta.lastAccessedAt = timestamp;
		mergeDisplayFieldsIntoMeta(existing.meta, input);
		return existing;
	}
	return {
		key,
		schemaVersion: INVESTIGATION_SESSION_SCHEMA_VERSION,
		meta: buildMeta(input),
	};
}

export async function upsertEvidenceLayer(
	input: SessionInput,
	layer: Omit<InvestigationEvidenceLayer, "completedAt"> & {
		completedAt?: string;
	}
): Promise<InvestigationSessionRecord> {
	const key = buildInvestigationSessionKey(input.identity);
	if (!key) {
		throw new InvestigationStoreError("unknown", "Invalid session identity");
	}

	return withSessionKeyLock(key, async () => {
		try {
			const record = await upsertSessionBase(key, input);
			record.evidence = {
				...layer,
				removed: layer.removed ?? EMPTY_REMOVED_EVIDENCE,
				completedAt: layer.completedAt ?? nowIso(),
			};
			record.meta.lastAccessedAt = nowIso();
			await putSession(record);
			await evictOldestBeyond(MAX_INVESTIGATION_SESSIONS);
			return record;
		} catch (err) {
			const wrapped = wrapStoreError(err);
			if (wrapped.code === "quota_exceeded") {
				await evictOldestBeyond(
					Math.max(1, MAX_INVESTIGATION_SESSIONS - 1),
					key
				);
				try {
					const record = await upsertSessionBase(key, input);
					record.evidence = {
						...layer,
						removed: layer.removed ?? EMPTY_REMOVED_EVIDENCE,
						completedAt: layer.completedAt ?? nowIso(),
					};
					record.meta.lastAccessedAt = nowIso();
					await putSession(record);
					await evictOldestBeyond(MAX_INVESTIGATION_SESSIONS);
					return record;
				} catch (retryErr) {
					throw wrapStoreError(retryErr);
				}
			}
			throw wrapped;
		}
	});
}

export async function upsertRcaLayer(
	input: SessionInput,
	layer: Omit<InvestigationRcaLayer, "completedAt"> & { completedAt?: string }
): Promise<InvestigationSessionRecord> {
	const key = buildInvestigationSessionKey(input.identity);
	if (!key) {
		throw new InvestigationStoreError("unknown", "Invalid session identity");
	}

	return withSessionKeyLock(key, async () => {
		try {
			const record = await upsertSessionBase(key, input);
			record.rca = {
				...layer,
				completedAt: layer.completedAt ?? nowIso(),
			};
			record.meta.lastAccessedAt = nowIso();
			await putSession(record);
			await evictOldestBeyond(MAX_INVESTIGATION_SESSIONS);
			return record;
		} catch (err) {
			const wrapped = wrapStoreError(err);
			if (wrapped.code === "quota_exceeded") {
				await evictOldestBeyond(
					Math.max(1, MAX_INVESTIGATION_SESSIONS - 1),
					key
				);
				try {
					const record = await upsertSessionBase(key, input);
					record.rca = {
						...layer,
						completedAt: layer.completedAt ?? nowIso(),
					};
					record.meta.lastAccessedAt = nowIso();
					await putSession(record);
					await evictOldestBeyond(MAX_INVESTIGATION_SESSIONS);
					return record;
				} catch (retryErr) {
					throw wrapStoreError(retryErr);
				}
			}
			throw wrapped;
		}
	});
}

export async function deleteRcaLayer(key: string): Promise<void> {
	await withSessionKeyLock(key, async () => {
		const existing = await getSession(key);
		if (!existing) return;
		delete existing.rca;
		existing.meta.lastAccessedAt = nowIso();
		if (!existing.evidence && !existing.rca) {
			await deleteSession(key);
			return;
		}
		await putSession(existing);
	});
}

/** Run fresh evidence also invalidates RCA (built on old corpus). */
export async function clearEvidenceAndRcaLayers(key: string): Promise<void> {
	cancelPendingSessionWrite(key);
	await withSessionKeyLock(key, async () => {
		await deleteSession(key);
	});
}
