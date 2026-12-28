import type { HostAppAPI } from "@cognite/app-sdk";
import { QueryClientProvider } from "@tanstack/react-query";
import { act, renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

import {
	AskAtlasPaiaContext,
	type AskAtlasPaiaContextType,
	useAskAtlasPaia,
} from "@/hooks/useAskAtlasPaia";
import type { OpenAskAtlasPaiaParams } from "@/services/openAskAtlasPaia";
import { createMockHostAppApi } from "@/test/createMockHostAppApi";
import { createTestQueryClient } from "@/test/createTestQueryClient";

function createWrapper(deps: AskAtlasPaiaContextType) {
	const queryClient = createTestQueryClient();
	return ({ children }: { children: ReactNode }) => (
		<QueryClientProvider client={queryClient}>
			<AskAtlasPaiaContext.Provider value={deps}>
				{children}
			</AskAtlasPaiaContext.Provider>
		</QueryClientProvider>
	);
}

describe(useAskAtlasPaia.name, () => {
	it("reports an error when the host API is unavailable", async () => {
		const openAskAtlas = vi.fn(async () => undefined);
		const deps: AskAtlasPaiaContextType = {
			useHostAppApi: () => null,
			openAskAtlas,
		};
		const { result } = renderHook(() => useAskAtlasPaia(), {
			wrapper: createWrapper(deps),
		});

		await act(async () => {
			await expect(
				result.current.openAskAtlas({
					sessionKey: "session-1",
					rcaText: "# RCA draft",
				})
			).rejects.toThrow(/fusion/i);
		});

		expect(openAskAtlas).not.toHaveBeenCalled();
		await waitFor(() => {
			expect(result.current.error?.message).toMatch(/fusion/i);
		});
	});

	it("opens PAIA through the service when the host API is available", async () => {
		const api = createMockHostAppApi({
			sendAgentLayoutMode: vi.fn(async () => undefined),
		});
		const openAskAtlas = vi.fn(
			async (_hostApi: HostAppAPI, params: OpenAskAtlasPaiaParams) => {
				expect(params).toEqual({
					sessionKey: "session-1",
					rcaText: "# RCA draft",
				});
			}
		);
		const deps: AskAtlasPaiaContextType = {
			useHostAppApi: () => api,
			openAskAtlas,
		};

		const { result } = renderHook(() => useAskAtlasPaia(), {
			wrapper: createWrapper(deps),
		});

		await act(async () => {
			await result.current.openAskAtlas({
				sessionKey: "session-1",
				rcaText: "# RCA draft",
			});
		});

		await waitFor(() => {
			expect(result.current.isOpening).toBe(false);
		});
		expect(openAskAtlas).toHaveBeenCalledWith(api, {
			sessionKey: "session-1",
			rcaText: "# RCA draft",
		});
		expect(result.current.error).toBeNull();
	});
});
