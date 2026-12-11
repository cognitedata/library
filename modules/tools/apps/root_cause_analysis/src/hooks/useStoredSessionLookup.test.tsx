import { QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

import { useStoredSessionLookup } from "@/hooks/useStoredSessionLookup";
import {
	INVESTIGATION_SESSION_SCHEMA_VERSION,
	type InvestigationSessionRecord,
} from "@/services/investigationSessionStore";
import { createTestQueryClient } from "@/test/createTestQueryClient";

function createWrapper() {
	const queryClient = createTestQueryClient();
	return ({ children }: { children: ReactNode }) => (
		<QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
	);
}

const mockSession: InvestigationSessionRecord = {
	key: "session-1",
	schemaVersion: INVESTIGATION_SESSION_SCHEMA_VERSION,
	meta: {
		assetSpace: "cdf_cdm",
		assetExternalId: "pump-1",
		problemDescription: "High vibration",
		assetName: "Pump 1",
		savedAt: "2026-07-01T12:00:00.000Z",
		lastAccessedAt: "2026-07-01T12:00:00.000Z",
	},
	rca: {
		text: "# Draft",
		causeMapLevels: [],
		completedAt: "2026-07-01T12:30:00.000Z",
	},
};

describe(useStoredSessionLookup.name, () => {
	it("reports isTracking false and isChecking false when not in investigation flow", () => {
		const fetchStoredSession = vi.fn(async () => mockSession);
		const { result } = renderHook(
			() =>
				useStoredSessionLookup({
					activeFlow: null,
					sessionKey: "session-1",
					fetchStoredSession,
					select: (session) => session?.rca?.completedAt ?? null,
				}),
			{ wrapper: createWrapper() }
		);

		expect(result.current.isTracking).toBe(false);
		expect(result.current.isChecking).toBe(false);
		expect(result.current.data).toBeNull();
		expect(fetchStoredSession).not.toHaveBeenCalled();
	});

	it("reports isChecking true while lookup is pending and resolves selected data", async () => {
		let resolveSession: (value: InvestigationSessionRecord | null) => void =
			() => undefined;
		const fetchStoredSession = vi.fn(
			() =>
				new Promise<InvestigationSessionRecord | null>((resolve) => {
					resolveSession = resolve;
				})
		);

		const { result } = renderHook(
			() =>
				useStoredSessionLookup({
					activeFlow: "investigation",
					sessionKey: "session-1",
					fetchStoredSession,
					select: (session) => session?.rca?.completedAt ?? null,
				}),
			{ wrapper: createWrapper() }
		);

		expect(result.current.isTracking).toBe(true);
		expect(result.current.isChecking).toBe(true);
		expect(result.current.data).toBeNull();

		resolveSession(mockSession);

		await waitFor(() => {
			expect(result.current.isChecking).toBe(false);
		});
		expect(result.current.isResolved).toBe(true);
		expect(result.current.data).toBe("2026-07-01T12:30:00.000Z");
	});
});
