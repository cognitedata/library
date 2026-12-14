/**
 * Shared helpers for Cognite SDK / HTTP errors from DMS and core APIs.
 */

import type { BlueprintReference } from "@/Blueprint/typings";
import { getHttpStatus } from "@/utils/cdf/dms-concurrency";

export function getCogniteHttpStatus(error: unknown): number | undefined {
  return getHttpStatus(error);
}

export function getCogniteErrorCode(error: unknown): number | string | undefined {
  if (error != null && typeof error === "object" && "code" in error) {
    const c = (error as { code?: unknown }).code;
    if (typeof c === "number" || typeof c === "string") return c;
  }
  return undefined;
}

/** Lock / version conflict — retry with backoff. */
export function isConcurrencyConflict(error: unknown): boolean {
  return getHttpStatus(error) === 409 || getCogniteErrorCode(error) === 409;
}

function cogniteErrorMessage(error: unknown): string {
  if (!error || typeof error !== "object") return "";
  const e = error as { message?: unknown; errorMessage?: unknown };
  const m = e.message ?? e.errorMessage;
  return typeof m === "string" ? m : "";
}

const BATCH_SIZE_HINT = "items size must be between 1 and 1000";

/** Invalid batch size on instances.upsert (400). */
export function isBatchSizeError(error: unknown): boolean {
  if (getHttpStatus(error) !== 400) return false;
  return cogniteErrorMessage(error).includes(BATCH_SIZE_HINT);
}

/** Save intentionally skipped (incomplete canvas export, rule graph guard, etc.) — not a network failure. */
export class BlueprintSaveSkippedError extends Error {
  readonly reason: string;

  constructor(reason: string) {
    super(reason);
    this.name = "BlueprintSaveSkippedError";
    this.reason = reason;
  }
}

export function isBlueprintSaveSkippedError(error: unknown): error is BlueprintSaveSkippedError {
  return error instanceof BlueprintSaveSkippedError;
}

/**
 * A write refused because the blueprint is in Recently deleted, or is gone for good while an
 * editor still has it open. Retrying cannot help; the page stops saving and says so.
 */
export class BlueprintArchivedSaveError extends BlueprintSaveSkippedError {
  /** True when the blueprint no longer exists (deleted permanently), not just archived. */
  readonly removedForGood: boolean;

  constructor(removedForGood = false) {
    super(
      removedForGood
        ? "This blueprint was deleted permanently. Your changes are not saved."
        : "This blueprint was moved to Recently deleted. Your changes are not saved."
    );
    this.name = "BlueprintArchivedSaveError";
    this.removedForGood = removedForGood;
  }
}

export function isBlueprintArchivedSaveError(error: unknown): error is BlueprintArchivedSaveError {
  return error instanceof BlueprintArchivedSaveError;
}

/**
 * Loading a blueprint that is in Recently deleted. Thrown before any of its canvas is read, so a
 * deleted blueprint is never loaded (and so never saved).
 */
export class BlueprintInRecentlyDeletedError extends Error {
  readonly blueprint: BlueprintReference;

  constructor(blueprint: BlueprintReference) {
    super("This blueprint is in Recently deleted");
    this.name = "BlueprintInRecentlyDeletedError";
    this.blueprint = blueprint;
  }
}

/** Client errors (4xx) that retrying the same request cannot fix. */
export function isRejectedRequest(error: unknown): boolean {
  const status = getHttpStatus(error);
  return status !== undefined && status >= 400 && status < 500 && status !== 408 && status !== 429;
}
