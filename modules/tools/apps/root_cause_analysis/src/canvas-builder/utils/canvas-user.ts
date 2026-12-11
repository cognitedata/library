/**
 * Resolve the CDF user identity stored on industrial canvas root nodes.
 */

import type { CogniteClient } from "@cognite/sdk";

import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { DEFAULT_USER_ID } from "../constants";

let cachedCanvasUserId: Promise<string> | undefined;

/**
 * Returns the current principal id for canvas metadata (`createdBy` / `updatedBy`).
 * Prefers `userIdentifier` from `profiles.me()` (stable CDF principal id), not email.
 * Falls back to {@link DEFAULT_USER_ID} when the profile API is unavailable.
 *
 * Result is cached for the lifetime of the module (one profile lookup per session).
 */
export async function resolveCanvasUserId(
	client: CogniteClient
): Promise<string> {
	cachedCanvasUserId ??= fetchCanvasUserId(client);
	return cachedCanvasUserId;
}

async function fetchCanvasUserId(client: CogniteClient): Promise<string> {
	try {
		const profile = await cdfTaskRunner.schedule(() => client.profiles.me());

		const userIdentifier =
			typeof profile.userIdentifier === "string"
				? profile.userIdentifier.trim()
				: "";
		if (userIdentifier) return userIdentifier;

		const displayName =
			typeof profile.displayName === "string" ? profile.displayName.trim() : "";
		if (displayName) return displayName;

		const email = typeof profile.email === "string" ? profile.email.trim() : "";
		if (email) return email;
	} catch {
		// Use default when running without profile scope or offline
	}

	return DEFAULT_USER_ID;
}
